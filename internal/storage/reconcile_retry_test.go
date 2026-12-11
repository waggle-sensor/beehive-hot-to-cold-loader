package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"beehive-hot-to-cold-loader/internal/archive"
	"beehive-hot-to-cold-loader/internal/control"
)

func TestTransientInfluxQuery(t *testing.T) {
	for _, test := range []struct {
		err  error
		want bool
	}{
		{influxHTTPError(http.StatusTooManyRequests), true},
		{influxHTTPError(http.StatusServiceUnavailable), true},
		{influxHTTPError(http.StatusInternalServerError), false},
		{influxHTTPError(http.StatusUnauthorized), false},
		{context.DeadlineExceeded, true},
		{syscall.ECONNRESET, true},
		{io.ErrUnexpectedEOF, true},
		{io.EOF, false},
		{errors.New("malformed annotated CSV"), false},
	} {
		if got := transientInfluxQuery(t.Context(), test.err); got != test.want {
			t.Errorf("%v: transient=%t, want %t", test.err, got, test.want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if transientInfluxQuery(ctx, context.DeadlineExceeded) {
		t.Fatal("parent cancellation is not a transient Flux failure")
	}
	body := influxQueryBody{Reader: iotest.ErrReader(io.ErrUnexpectedEOF), ctx: t.Context()}
	if err := DecodeCSV(body, nil, 0, 0); !errors.Is(err, errTransientInfluxQuery) {
		t.Fatalf("truncated response lost its retry classification: %v", err)
	}
}

func newRetryRunner(t *testing.T, worker *Worker, state, day string) (*archive.Runner, *control.Job) {
	t.Helper()
	store, err := control.Open(filepath.Join(state, "control.db"), "waggle", "https://archive.fixture/sage", day)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.DB.Close() })
	_, end, err := control.Bounds(day)
	if err != nil {
		t.Fatal(err)
	}
	job, err := store.Next(end.Add(48*time.Hour), 24*time.Hour)
	if err != nil || job == nil {
		t.Fatalf("open fenced job: %v", err)
	}
	runner := &archive.Runner{Store: store, Worker: worker, Root: filepath.Join(state, "jobs"), ProfileSteps: true}
	return runner, job
}

func advanceRetryJob(t *testing.T, runner *archive.Runner, job *control.Job, state string) {
	t.Helper()
	for steps := 0; job.State != state && steps < 3; steps++ {
		if err := runner.Step(t.Context(), job); err != nil {
			t.Fatal(err)
		}
	}
	if job.State != state {
		t.Fatalf("wanted %s, got %s", state, job.State)
	}
}

// TestReconcileRetryJournal exercises a real durable job with an injected Flux
// failure. Reopening the store models a process restart between attempts.
func TestReconcileRetryJournal(t *testing.T) {
	binary := os.Getenv("SAGE_ARCHIVE_DUCKDB2")
	if binary == "" {
		t.Skip("set SAGE_ARCHIVE_DUCKDB2 to DuckDB 2.0")
	}
	const day = "2024-11-10"
	start, _, err := control.Bounds(day)
	if err != nil {
		t.Fatal(err)
	}
	at := start.Add(time.Nanosecond).Format(time.RFC3339Nano)
	for _, tc := range []struct {
		name             string
		status           int
		changeRaw        bool
		changeNormalized bool
		mismatch         bool
		overlap          bool
	}{
		{name: "reuse both", status: 503},
		{name: "regenerate normalized", status: 503, changeNormalized: true},
		{name: "reject changed raw", status: 503, changeRaw: true},
		{name: "rewind on mismatch", status: 503, mismatch: true},
		{name: "retain raw with overlap", status: 503, overlap: true},
		{name: "rewind on permanent HTTP error", status: 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			tool := filepath.Join(root, "influxd")
			lp := fmt.Sprintf("point,plugin=p value=7i %d\n", start.UnixNano()+1)
			if err := os.WriteFile(tool, []byte("#!/bin/sh\ncat <<'END'\n"+lp+"END\n"), 0700); err != nil {
				t.Fatal(err)
			}
			failed := false
			queryCalls := 0
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				code := http.StatusOK
				body := ""
				switch req.URL.Path {
				case "/api/v2/buckets/bucket":
					body = `{"id":"bucket","name":"waggle","orgID":"org"}`
				case "/api/v2/orgs":
					body = `{"orgs":[{"id":"org","name":"waggle"}]}`
				case "/api/v2/query":
					queryCalls++
					if !failed {
						failed = true
						code = tc.status
						break
					}
					var query struct{ Query string }
					if err := json.NewDecoder(req.Body).Decode(&query); err != nil {
						return nil, err
					}
					if strings.Contains(query.Query, day+"T00:00:00Z") {
						value := 7
						if tc.mismatch {
							value = 8
						}
						body = "#datatype,string,long,dateTime:RFC3339,long,string,string,string\n" +
							",result,table,_time,_value,_field,_measurement,plugin\n" +
							fmt.Sprintf(",,0,%s,%d,value,point,p\n", at, value)
					}
				default:
					return nil, fmt.Errorf("unexpected request path %s", req.URL.Path)
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			worker := &Worker{
				Influx: Influx{URL: "http://influx.fixture", Bucket: "waggle", BucketID: "bucket", Org: "waggle",
					Binary: tool, Engine: root, Client: client},
				Duck:                 DuckDB{Binary: binary, Work: root, Memory: "256MB"},
				ReconcileReuseExport: true, ReconcileOverlap: tc.overlap,
			}
			runner, job := newRetryRunner(t, worker, root, day)
			advanceRetryJob(t, runner, job, "EXPORTED")
			err := runner.Step(t.Context(), job)
			if tc.status == 401 {
				if err == nil || job.State != "EXPORTING" || job.ReconcileRetry != nil {
					t.Fatalf("permanent failure: %s, %v", job.State, err)
				}
				return
			}
			if !errors.Is(err, control.ErrReconcileRetry) || job.State != "EXPORTED" || job.ReconcileRetry == nil {
				t.Fatalf("transient failure: %s, %v", job.State, err)
			}
			if err := runner.Store.DB.Close(); err != nil {
				t.Fatal(err)
			}
			runner, job = newRetryRunner(t, worker, root, day)
			if job.State != "EXPORTED" || job.ReconcileRetry == nil || job.ReconcileRetry.RawSHA256 == "" {
				t.Fatal("restart lost the retry checkpoint")
			}
			if days, err := runner.Store.Permit("after-restart", "fixture", []string{day}); err != nil || len(days) != 0 {
				t.Fatalf("retry released the day fence: %v, %v", days, err)
			}
			if tc.changeRaw || tc.changeNormalized {
				path := filepath.Join(job.Work, normalizedExportName)
				if tc.changeRaw {
					path = filepath.Join(job.Work, "export.parquet")
				}
				if err := os.WriteFile(path, []byte("changed"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			err = runner.Step(t.Context(), job)
			if tc.changeRaw || tc.mismatch {
				if err == nil || job.State != "EXPORTING" || job.ReconcileRetry != nil {
					t.Fatalf("invalid retry: %s, %v", job.State, err)
				}
				if tc.changeRaw && queryCalls != 1 {
					t.Fatalf("bad raw checksum should be caught before Flux, got %d calls", queryCalls)
				}
				return
			}
			if err != nil || job.State != "RECONCILED" || job.ReconcileRetry != nil || queryCalls != 25 {
				t.Fatalf("retry: %s, %d queries, %v", job.State, queryCalls, err)
			}
			if !tc.overlap {
				checkRetryProfile(t, job, !tc.changeNormalized)
			}
		})
	}
}

func checkRetryProfile(t *testing.T, job *control.Job, reused bool) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(job.Work, "operation-reconcile-*.json"))
	if err != nil || len(files) != 2 {
		t.Fatalf("expected two reconcile profiles: %v, %v", files, err)
	}
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var report operationProfile
		if err := json.Unmarshal(raw, &report); err != nil {
			t.Fatal(err)
		}
		if !report.Passed {
			continue
		}
		last := report.Steps[len(report.Steps)-1]
		if report.ReusedNormalizedExport != reused || last.Name != "exact_comparison" || last.Comparison == nil || !last.Comparison.Passed {
			t.Fatalf("unexpected successful retry profile: %+v", report)
		}
		return
	}
	t.Fatal("missing successful reconciliation")
}

// TestReconcileRetryBenchmark injects one 503 before the first hourly query to
// a real private Influx fixture, then measures failure-to-reconciliation time.
func TestReconcileRetryBenchmark(t *testing.T) {
	engine := os.Getenv("SAGE_RETRY_BENCH_ENGINE")
	if engine == "" {
		t.Skip("set SAGE_RETRY_BENCH_ENGINE to a private InfluxDB fixture")
	}
	root := os.Getenv("SAGE_RETRY_BENCH_OUTPUT")
	day := os.Getenv("SAGE_RETRY_BENCH_DAY")
	type result struct {
		ReuseExport   bool    `json:"reuse_export"`
		InitialExport float64 `json:"initial_export_seconds"`
		FailedAttempt float64 `json:"failed_attempt_seconds"`
		RetryExport   float64 `json:"retry_export_seconds"`
		RetryCompare  float64 `json:"retry_reconciliation_seconds"`
		TotalRecovery float64 `json:"failure_to_reconciled_seconds"`
	}
	var results []result
	for trial, reuse := range []bool{false, true} {
		state := filepath.Join(root, fmt.Sprintf("trial-%d", trial+1))
		if err := os.Mkdir(state, 0700); err != nil {
			t.Fatal(err)
		}
		reject := true
		calls := 0
		client := &http.Client{Timeout: 15 * time.Minute, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/api/v2/query" {
				if reject {
					reject = false
					return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(""))}, nil
				}
				calls++
			}
			return http.DefaultTransport.RoundTrip(req)
		})}
		worker := &Worker{
			Influx: Influx{Engine: engine, Bucket: "waggle", Org: "waggle", Client: client,
				Binary: os.Getenv("SAGE_RETRY_BENCH_INFLUXD"), URL: os.Getenv("SAGE_RETRY_BENCH_URL"),
				BucketID: os.Getenv("SAGE_RETRY_BENCH_BUCKET"), Token: os.Getenv("SAGE_RETRY_BENCH_TOKEN")},
			Duck:                 DuckDB{Binary: os.Getenv("SAGE_RETRY_BENCH_DUCKDB"), Work: state, Memory: "2GB"},
			ReconcileReuseExport: reuse,
		}
		runner, job := newRetryRunner(t, worker, state, day)
		sample := result{ReuseExport: reuse}
		advanceRetryJob(t, runner, job, "EXPORTING")
		began := time.Now()
		advanceRetryJob(t, runner, job, "EXPORTED")
		sample.InitialExport = time.Since(began).Seconds()
		began = time.Now()
		err := runner.Step(t.Context(), job)
		sample.FailedAttempt = time.Since(began).Seconds()
		if err == nil || errors.Is(err, control.ErrReconcileRetry) != reuse {
			t.Fatalf("unexpected first attempt for reuse=%t: %v", reuse, err)
		}
		recovery := time.Now()
		if !reuse {
			advanceRetryJob(t, runner, job, "EXPORTED")
			sample.RetryExport = time.Since(recovery).Seconds()
		}
		began = time.Now()
		advanceRetryJob(t, runner, job, "RECONCILED")
		sample.RetryCompare = time.Since(began).Seconds()
		sample.TotalRecovery = time.Since(recovery).Seconds()
		if calls != 24 {
			t.Fatalf("retry should reread every Flux hour, got %d", calls)
		}
		checkRetryProfile(t, job, reuse)
		results = append(results, sample)
		t.Logf("reuse=%t: initial export %.2fs, failed attempt %.2fs, recovery %.2fs", reuse, sample.InitialExport, sample.FailedAttempt, sample.TotalRecovery)
	}
	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "report.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
