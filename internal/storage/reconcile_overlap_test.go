package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"beehive-hot-to-cold-loader/internal/control"
)

// TestReconcileOverlapAB exercises the real worker against a deterministic CSV
// source. The artificial per-hour wait models latency, not a live Influx server.
func TestReconcileOverlapAB(t *testing.T) {
	binary := os.Getenv("SAGE_ARCHIVE_DUCKDB2")
	if binary == "" {
		t.Skip("set SAGE_ARCHIVE_DUCKDB2")
	}
	const day = "2024-11-10"
	const perHour = 5000
	dayStart, _, err := control.Bounds(day)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	raw := filepath.Join(root, "export.parquet")
	f, err := os.Create(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc, finish, release, err := newRecordEncoder(f, raw)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var hourly [24]string
	for hour := range hourly {
		var csv strings.Builder
		csv.WriteString("#datatype,string,long,dateTime:RFC3339,long,string,string,string,string\n" +
			",result,table,_time,_value,_field,_measurement,plugin,vsn\n")
		for i := range perHour {
			at := dayStart.Add(time.Duration(hour)*time.Hour + time.Duration(i)*time.Millisecond)
			fmt.Fprintf(&csv, ",,0,%s,%d,value,bench,p,W067\n", at.Format(time.RFC3339Nano), i)
			row := exportRecord{Seq: int64(hour*perHour + i + 1), Record: control.Record{
				Time: at.UnixNano(), Name: "bench", Kind: "int", Value: fmt.Sprint(i),
				Tags: map[string]string{"plugin": "p", "vsn": "W067"},
			}}
			if err = enc.Encode(row); err != nil {
				t.Fatal(err)
			}
		}
		hourly[hour] = csv.String()
	}
	if err = finish(); err != nil {
		t.Fatal(err)
	}

	for trial, overlap := range []bool{false, true, true, false, true} {
		work := t.TempDir()
		if err = os.Link(raw, filepath.Join(work, "export.parquet")); err != nil {
			t.Fatal(err)
		}
		job := &control.Job{ID: fmt.Sprint(trial), Day: day, State: "EXPORTED", Work: work}
		requested := 0
		// The last run changes one observation to prove the overlapped path
		// still fails at the comparison gate.
		mismatch := trial == 4
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hour := requested
			requested++
			if hour >= len(hourly) {
				return nil, fmt.Errorf("unexpected hour %d", hour)
			}
			timer := time.NewTimer(20 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-timer.C:
			}
			body := hourly[hour]
			if mismatch && hour == 23 {
				body = strings.Replace(body, ",4999,value,", ",-4999,value,", 1)
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		w := &Worker{Duck: DuckDB{Binary: binary, Work: work, Threads: 4},
			Influx:           Influx{URL: "http://influx.fixture", Org: "fixture", Bucket: "fixture", Client: client},
			ReconcileOverlap: overlap}
		err = w.Reconcile(context.Background(), job)
		if requested != 24 || (err != nil) != mismatch {
			t.Fatalf("trial %d: requested %d hours, mismatch=%t, error=%v", trial, requested, mismatch, err)
		}
		files, err := filepath.Glob(filepath.Join(work, "operation-reconcile-*.json"))
		if err != nil || len(files) != 1 {
			t.Fatalf("trial %d: profiles=%v, error=%v", trial, files, err)
		}
		report, err := os.ReadFile(files[0])
		if err != nil {
			t.Fatal(err)
		}
		var profile operationProfile
		if err = json.Unmarshal(report, &profile); err != nil {
			t.Fatal(err)
		}
		last := profile.Steps[len(profile.Steps)-1]
		if last.Name != "exact_comparison" || last.Failed != mismatch || profile.Passed == mismatch {
			t.Fatalf("trial %d: unexpected reconciliation profile %+v", trial, profile)
		}
		t.Logf("trial=%d overlap=%t mismatch=%t rows=%d total=%.3fs input_wall=%.3fs exact=%.3fs",
			trial, overlap, mismatch, perHour*len(hourly), profile.TotalSeconds,
			profile.TotalSeconds-last.Seconds, last.Seconds)
	}
}

// A failed normalizer must cancel the active HTTP read and wait for it to exit.
func TestReconcileOverlapCancelsSibling(t *testing.T) {
	work := t.TempDir()
	marker := filepath.Join(work, "flux-started")
	t.Setenv("SAGE_TEST_RECONCILE_FLUX_STARTED", marker)
	binary := filepath.Join(work, "fake-duckdb")
	script := `#!/bin/sh
while [ ! -e "$SAGE_TEST_RECONCILE_FLUX_STARTED" ]; do sleep 0.01; done
echo 'fixture normalization failed' >&2
exit 42
`
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "export.parquet"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	fluxCanceled := false
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if err := os.WriteFile(marker, nil, 0600); err != nil {
			return nil, err
		}
		<-req.Context().Done()
		fluxCanceled = true
		return nil, req.Context().Err()
	})}
	w := &Worker{Duck: DuckDB{Binary: binary, Work: work},
		Influx:           Influx{URL: "http://influx.fixture", Org: "fixture", Bucket: "fixture", Client: client},
		ReconcileOverlap: true}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := w.Reconcile(ctx, &control.Job{ID: "cancel", Day: "2024-11-10", State: "EXPORTED", Work: work})
	if err == nil || !strings.Contains(err.Error(), "fixture normalization failed") || !fluxCanceled {
		t.Fatalf("expected the original failure and a canceled Flux request, got %v (canceled=%t)", err, fluxCanceled)
	}
}
