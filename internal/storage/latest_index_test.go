// latest_index_test.go checks the standalone index for archive days and replaces a late day.

package storage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"beehive-hot-to-cold-loader/internal/control"
)

// TestLatestIndexPublishesArchiveDaysAndReplacesLateDay verifies the standalone index for archive days and replaces a late day.
// The test publishes and verifies the index before releasing the snapshot to readers.
// The first indexed job fills any previously published cold history.
// Subsequent jobs reuse the prior index and replace the affected day, including when a correction removes
// the day's last observation for a key.
func TestLatestIndexPublishesArchiveDaysAndReplacesLateDay(t *testing.T) {
	binary := os.Getenv("SAGE_ARCHIVE_DUCKDB2")
	if binary == "" {
		t.Skip("set SAGE_ARCHIVE_DUCKDB2")
	}
	ctx := context.Background()
	objects, _ := mockPelican(t)
	lakehouse := objects.Base.String()
	work := t.TempDir()
	store, err := control.Open(filepath.Join(work, "state.db"), "waggle", lakehouse, "2024-05-05")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	worker := Worker{Store: store, Catalog: &Catalog{IO: objects, Lakehouse: lakehouse},
		Duck: DuckDB{Binary: binary, Work: work, Threads: 2}}
	indexIO := worker.Catalog.indexIO()
	var firstObject string
	for i, run := range []struct{ day, mode, stem, measurement, end, rows string }{
		{"2024-05-05", "archive", "1", "removed", "2024-05-06", `[{"name":"removed","sensor":"es642","plugin":"app","days":["2024-05-05"]}]`},
		{"2024-05-06", "archive", "2", "retained", "2024-05-07", `[{"name":"removed","sensor":"es642","plugin":"app","days":["2024-05-05"]},{"name":"retained","sensor":null,"plugin":null,"days":["2024-05-06"]}]`},
		{"2024-05-05", "late", "3", "", "2024-05-07", `[{"name":"retained","sensor":null,"plugin":null,"days":["2024-05-06"]}]`},
	} {
		job := &control.Job{ID: run.stem, Work: t.TempDir(), Day: run.day, Mode: run.mode,
			Metadata: worker.Catalog.Location() + "/metadata/" + run.stem + ".metadata.json"}
		sql := "SELECT TIMESTAMPTZ_NS " + Q(run.day+"T01:00:00Z") +
			" AS time, 'W067' AS vsn, " + Q(run.measurement) +
			" AS name, CASE WHEN " + Q(run.measurement) + " = 'removed' THEN 'app' END AS plugin," +
			" CASE WHEN " + Q(run.measurement) + " = 'removed' THEN MAP {'sensor':'es642'} " +
			" ELSE MAP{}::MAP(VARCHAR,VARCHAR) END AS meta WHERE " + Q(run.measurement) + " <> ''"
		if _, err = worker.Duck.Run(ctx, "COPY ("+sql+") TO "+Q(filepath.Join(job.Work, "expected.parquet"))+" (FORMAT PARQUET);"); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err = worker.publishLatestIndex(ctx, job, ""); err != nil {
				t.Fatal(err)
			}
		}
		location, err := worker.Catalog.indexObject(job.Metadata)
		if err != nil || location != lakehouse+"/indexes/observations/sage-"+run.stem+".parquet" {
			t.Fatalf("unexpected index path %q: %v", location, err)
		}
		if i == 0 {
			firstObject = location
		}
		raw, err := indexIO.readFile(ctx, location)
		if err != nil {
			t.Fatal(err)
		}
		if err = checkIndexHeader(raw, job.Metadata, "2024-05-05", run.end); err != nil {
			t.Fatal(err)
		}
		readback := filepath.Join(job.Work, "readback.parquet")
		if err = os.WriteFile(readback, raw, 0600); err != nil {
			t.Fatal(err)
		}
		got, err := worker.Duck.Run(ctx, "SELECT name,sensor,plugin,days FROM ("+Parquet([]string{readback})+") ORDER BY name")
		if err != nil || strings.Join(strings.Fields(string(got)), "") != run.rows {
			t.Fatalf("day %s: got %s: %v", run.day, got, err)
		}
		if err = store.Activate(job); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = indexIO.readFile(ctx, firstObject); err != nil {
		t.Fatalf("previous snapshot index did not remain available: %v", err)
	}
}
