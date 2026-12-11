// This opt-in benchmark compares engine export passes on a stopped InfluxDB
// fixture. The multi-day splitter is experimental and is used only here.
package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"beehive-hot-to-cold-loader/internal/control"
	"github.com/apache/arrow-go/v18/parquet/file"
)

type exportWindow struct {
	day         string
	start, stop time.Time
}

type exportOutput struct {
	path     string
	file     *os.File
	encoder  recordEncoder
	finish   func() error
	sequence int64
}

type exportSplitter struct {
	start   time.Time
	outputs []exportOutput
}

// Encode routes each record to its UTC day and assigns the same day-local
// sequence it would receive in a standalone export.
func (s *exportSplitter) Encode(input any) error {
	record := input.(exportRecord)
	index := int((record.Time - s.start.UnixNano()) / int64(24*time.Hour))
	if index < 0 || index >= len(s.outputs) {
		return fmt.Errorf("export record outside the requested UTC days: %d", record.Time)
	}
	output := &s.outputs[index]
	output.sequence++
	record.Seq = output.sequence
	return output.encoder.Encode(record)
}

func exportDaysInOnePass(ctx context.Context, influx Influx, windows []exportWindow, paths []string) error {
	start, stop := windows[0].start, windows[len(windows)-1].stop
	splitter := &exportSplitter{start: start, outputs: make([]exportOutput, len(paths))}
	for i, path := range paths {
		pending, err := os.Create(path + ".pending")
		if err != nil {
			return err
		}
		defer pending.Close()
		encoder, finish, release, err := newRecordEncoder(pending, path)
		if err != nil {
			return err
		}
		defer release()
		splitter.outputs[i] = exportOutput{path: path, file: pending, encoder: encoder, finish: finish}
	}
	command := exec.CommandContext(ctx, influx.Binary, "inspect", "export-lp", "--bucket-id", influx.BucketID,
		"--engine-path", influx.Engine, "--start", start.Format(time.RFC3339Nano),
		"--end", stop.Format(time.RFC3339Nano), "--output-path", "-")
	command.Stderr = os.Stderr
	stdout, err := command.StdoutPipe()
	if err != nil {
		return err
	}
	if err := command.Start(); err != nil {
		return err
	}
	if err := streamExport(stdout, splitter, start.UnixNano(), stop.UnixNano()); err != nil {
		_ = command.Process.Kill()
		_ = command.Wait()
		return err
	}
	if err := command.Wait(); err != nil {
		return err
	}
	for _, output := range splitter.outputs {
		if err := output.finish(); err != nil {
			return err
		}
		if err := output.file.Sync(); err != nil {
			return err
		}
		if err := output.file.Close(); err != nil {
			return err
		}
		if err := os.Rename(output.path+".pending", output.path); err != nil {
			return err
		}
	}
	return nil
}

func readExportIO(t *testing.T) map[string]uint64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		t.Fatal(err)
	}
	usage := map[string]uint64{}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		usage[strings.TrimSuffix(fields[0], ":")] = value
	}
	return usage
}

func compareExportBytes(leftPath, rightPath string) (bool, error) {
	left, err := os.Open(leftPath)
	if err != nil {
		return false, err
	}
	defer left.Close()
	right, err := os.Open(rightPath)
	if err != nil {
		return false, err
	}
	defer right.Close()

	leftBlock, rightBlock := make([]byte, 1<<20), make([]byte, 1<<20)
	for {
		leftBytes, leftErr := io.ReadFull(left, leftBlock)
		rightBytes, rightErr := io.ReadFull(right, rightBlock)
		if leftBytes != rightBytes || !bytes.Equal(leftBlock[:leftBytes], rightBlock[:rightBytes]) {
			return false, nil
		}
		if errors.Is(leftErr, io.EOF) || errors.Is(leftErr, io.ErrUnexpectedEOF) {
			if leftErr == rightErr {
				return true, nil
			}
		}
		if leftErr != nil || rightErr != nil {
			return false, errors.Join(leftErr, rightErr)
		}
	}
}

// Prove that every identity has the same ordered value history. Export ordering
// between unrelated identities can vary, especially when the WAL is replayed.
func compareExportReplay(ctx context.Context, duck DuckDB, left, right string) error {
	projection := func(path string) string {
		return "SELECT time, name, tags, kind, value, row_number() OVER (PARTITION BY time, name, tags ORDER BY seq) AS replay" +
			" FROM read_parquet(" + Q(path) + ")"
	}
	_, err := duck.Run(ctx, "WITH a AS ("+projection(left)+"), b AS ("+projection(right)+") "+
		"SELECT CASE WHEN count(*) = 0 THEN true ELSE error('per-identity replay differs') END "+
		"FROM a FULL OUTER JOIN b USING (time, name, tags, replay) "+
		"WHERE a.replay IS NULL OR b.replay IS NULL OR a.kind IS DISTINCT FROM b.kind OR a.value IS DISTINCT FROM b.value;")
	return err
}

func TestEngineExportReplayComparison(t *testing.T) {
	binary := os.Getenv("SAGE_ARCHIVE_DUCKDB2")
	if binary == "" {
		t.Skip("set SAGE_ARCHIVE_DUCKDB2 to the DuckDB 2.0 CLI")
	}
	root := t.TempDir()
	duck := DuckDB{Binary: binary, Work: root, Threads: 2, Memory: "256MB"}
	write := func(name, values string) string {
		t.Helper()
		path := filepath.Join(root, name+".parquet")
		if _, err := duck.Run(t.Context(), "COPY (SELECT * FROM (VALUES "+values+") "+
			"AS rows(time, name, tags, kind, value, seq)) TO "+Q(path)+" (FORMAT PARQUET);"); err != nil {
			t.Fatal(err)
		}
		return path
	}
	baseline := write("baseline", `(1,'a','{}','int','10',1),(1,'b','{}','int','20',2),(1,'a','{}','int','11',3)`)
	reordered := write("reordered", `(1,'b','{}','int','20',1),(1,'a','{}','int','10',2),(1,'a','{}','int','11',3)`)
	if err := compareExportReplay(t.Context(), duck, baseline, reordered); err != nil {
		t.Fatalf("independent identities may be reordered: %v", err)
	}
	changed := write("changed", `(1,'b','{}','int','20',1),(1,'a','{}','int','11',2),(1,'a','{}','int','10',3)`)
	if err := compareExportReplay(t.Context(), duck, baseline, changed); err == nil || !strings.Contains(err.Error(), "per-identity replay differs") {
		t.Fatalf("must reject reversed overwrites, got %v", err)
	}
}

type engineExportSample struct {
	Mode              string           `json:"mode"`
	Seconds           float64          `json:"seconds"`
	Rows              map[string]int64 `json:"rows_by_day"`
	StagedBytes       int64            `json:"peak_logical_staged_bytes"`
	LogicalReadBytes  uint64           `json:"logical_read_bytes"`
	PhysicalReadBytes uint64           `json:"physical_read_bytes"`
	ByteIdenticalDays []string         `json:"byte_identical_days"`
}

// TestEngineExportPasses measures production one-day export calls and an
// experimental single scan on the same read-only, frozen engine. Run on Linux
// with the same influxd version as the fixture and a fresh output directory.
func TestEngineExportPasses(t *testing.T) {
	engine := os.Getenv("SAGE_EXPORT_BENCH_ENGINE")
	if engine == "" {
		t.Skip("set SAGE_EXPORT_BENCH_ENGINE to a stopped fixture's engine")
	}
	influx := Influx{
		Engine: engine, BucketID: os.Getenv("SAGE_EXPORT_BENCH_BUCKET"),
		Binary: os.Getenv("SAGE_EXPORT_BENCH_INFLUXD"),
	}
	root := os.Getenv("SAGE_EXPORT_BENCH_OUTPUT")
	firstDay := os.Getenv("SAGE_EXPORT_BENCH_START")
	duck := DuckDB{Binary: os.Getenv("SAGE_EXPORT_BENCH_DUCKDB"), Work: root, Threads: 2, Memory: "2GB"}
	if influx.BucketID == "" || influx.Binary == "" || root == "" || firstDay == "" || duck.Binary == "" {
		t.Fatal("fixture bucket, influxd and DuckDB binaries, output directory, and UTC start date are required")
	}
	start, _, err := control.Bounds(firstDay)
	if err != nil {
		t.Fatal(err)
	}
	var windows []exportWindow
	for i := 0; i < 3; i++ {
		day := start.AddDate(0, 0, i)
		windows = append(windows, exportWindow{day.Format(time.DateOnly), day, day.AddDate(0, 0, 1)})
	}
	var samples []engineExportSample
	var baseline []string
	for index, mode := range []string{"daily", "multi", "multi", "daily"} {
		directory := filepath.Join(root, fmt.Sprintf("%d-%s", index+1, mode))
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		var paths []string
		for _, window := range windows {
			paths = append(paths, filepath.Join(directory, window.day+".parquet"))
		}
		t.Logf("starting %s", filepath.Base(directory))
		before := readExportIO(t)
		began := time.Now()
		if mode == "multi" {
			if err := exportDaysInOnePass(t.Context(), influx, windows, paths); err != nil {
				t.Fatal(err)
			}
		} else {
			for index, window := range windows {
				if err := influx.Export(t.Context(), window.day, paths[index]); err != nil {
					t.Fatal(err)
				}
			}
		}
		seconds := time.Since(began).Seconds()
		after := readExportIO(t)
		sample := engineExportSample{
			Mode: mode, Seconds: seconds, Rows: map[string]int64{},
			LogicalReadBytes:  after["rchar"] - before["rchar"],
			PhysicalReadBytes: after["read_bytes"] - before["read_bytes"],
		}
		for index, path := range paths {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			sample.StagedBytes += info.Size()
			parquet, err := file.OpenParquetFile(path, false)
			if err != nil {
				t.Fatal(err)
			}
			sample.Rows[windows[index].day] = parquet.NumRows()
			if err := parquet.Close(); err != nil {
				t.Fatal(err)
			}
			if baseline == nil {
				continue
			}
			sameBytes, err := compareExportBytes(baseline[index], path)
			if err != nil {
				t.Fatal(err)
			}
			if sameBytes {
				sample.ByteIdenticalDays = append(sample.ByteIdenticalDays, windows[index].day)
				continue
			}
			t.Logf("checking record-level replay for %s on %s", mode, windows[index].day)
			if err := compareExportReplay(t.Context(), duck, baseline[index], path); err != nil {
				t.Fatalf("%s output for %s: %v", mode, windows[index].day, err)
			}
		}
		if baseline == nil {
			baseline = paths
		}
		samples = append(samples, sample)
		t.Logf("%s %.2f s, %d logical read bytes, %d physical read bytes, %d output bytes",
			mode, sample.Seconds, sample.LogicalReadBytes, sample.PhysicalReadBytes, sample.StagedBytes)
	}
	report, err := json.MarshalIndent(samples, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "report.json"), report, 0o600); err != nil {
		t.Fatal(err)
	}
}
