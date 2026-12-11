// worker.go is one archival day: export, reconcile, build, commit, verify,
// delete, and confirm the hot interval is empty.

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"beehive-hot-to-cold-loader/internal/control"
	"github.com/apache/arrow-go/v18/parquet/file"
)

// Worker holds the stores used by every stage of one job. Build and comparison
// thread counts are copied onto short-lived DuckDB sessions so they do not
// change normalization.
type Worker struct {
	Store                          *control.Store // the job store
	Influx                         Influx         // the InfluxDB client
	Duck                           DuckDB         // the DuckDB session
	BuildThreads, BuildSortThreads int            // the number of threads to use for the build
	Catalog                        *Catalog       // the catalog client
	Bootstrap                      *Pelican       // the Pelican client
	BootstrapHead, BootstrapBefore string         // the bootstrap head and before
	LatestIndex                    bool           // publish the snapshot's Parquet day index
	ReconcileOverlap               bool           // overlap normalization and Influx extraction
	ReconcileReuseExport           bool           // reuse the fenced export after transient Flux failures
}

// Export writes the engine's line protocol for the job day to local Parquet.
func (w *Worker) Export(ctx context.Context, job *control.Job) error {
	job.ReconcileRetry = nil
	if e := w.Influx.ValidateSource(ctx); e != nil {
		return e
	}
	return w.Influx.Export(ctx, job.Day, filepath.Join(job.Work, "export.parquet"))
}

// Reconcile keeps the highest sequence for each exported identity, then proves
// that result against a fresh Influx query of the same day.
func (w *Worker) Reconcile(ctx context.Context, job *control.Job) (err error) {
	profile := newOperationProfile(job, "reconcile", w.Duck)
	defer func() { profile.finish(job.Work, err) }()
	comparison := w.comparisonDuck()
	inputs := reconciliationInputs{
		raw:        filepath.Join(job.Work, "export.parquet"),
		normalized: filepath.Join(job.Work, normalizedExportName),
		stats:      filepath.Join(job.Work, "export-dedup.json"),
	}
	canResume := w.ReconcileReuseExport && job.Mode == "archive" && job.State == "EXPORTED"
	if canResume && job.ReconcileRetry != nil {
		err = profile.measure("validate_retry_checkpoint", func() error {
			return inputs.validate(*job.ReconcileRetry)
		})
		if err != nil {
			return err
		}
		profile.ReusedNormalizedExport = inputs.normalizationComplete
	}
	normalize := func(ctx context.Context) error { return inputs.normalize(ctx, w.Duck) }
	query := filepath.Join(job.Work, "influx.parquet")
	extract := func(ctx context.Context) error { return w.Influx.Query(ctx, job.Day, query) }
	if w.ReconcileOverlap {
		var normalization, influxRead time.Duration
		err = profile.measure("reconcile_inputs_overlap", func() error {
			ctx, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			done := make(chan struct{})
			go func() {
				defer close(done)
				began := time.Now()
				e := normalize(ctx)
				normalization = time.Since(began)
				if e != nil {
					cancel(e)
				}
			}()
			began := time.Now()
			e := extract(ctx)
			influxRead = time.Since(began)
			if e != nil {
				cancel(e)
			}
			<-done
			return context.Cause(ctx)
		})
		profile.Steps[len(profile.Steps)-1].ParallelWallSeconds = map[string]float64{
			"normalization": normalization.Seconds(), "influx_extraction": influxRead.Seconds(),
		}
	} else {
		err = profile.measure("normalization", func() error { return normalize(ctx) })
		if err == nil {
			err = profile.measure("influx_extraction", func() error { return extract(ctx) })
		}
	}
	if err != nil {
		if canResume && ctx.Err() == nil && errors.Is(err, errTransientInfluxQuery) {
			queryErr := err
			err = profile.measure("save_retry_checkpoint", func() error { return inputs.save(job) })
			if err != nil {
				return fmt.Errorf("checkpoint after %v: %w", queryErr, err)
			}
			return fmt.Errorf("%w: %w", control.ErrReconcileRetry, queryErr)
		}
		return err
	}
	err = profile.compare(comparison, "exact_comparison", func(duck DuckDB) error {
		return duck.EqualReconciliation(ctx, inputs.normalized, query)
	})
	if err == nil {
		job.ReconcileRetry = nil
	}
	return err
}

// setup installs read-only HTTP secrets for the destination and, when present,
// the bootstrap lakehouse. Tokens are not written to profiles or journals.
func (w *Worker) setup() (string, error) {
	tok, e := w.Catalog.IO.token(false, 6*time.Hour+time.Minute)
	if e != nil {
		return "", e
	}
	setup := "LOAD httpfs; LOAD iceberg; CREATE SECRET archival_read (TYPE http, SCOPE " + Q(w.Catalog.Lakehouse) + ", BEARER_TOKEN " + Q(tok) + w.Duck.testHTTP + ");"
	if w.Bootstrap != nil {
		token, e := w.Bootstrap.token(false, 6*time.Hour+time.Minute)
		if e != nil {
			return "", e
		}
		setup += "CREATE SECRET bootstrap_read (TYPE http,SCOPE " + Q(w.Bootstrap.Base.String()) + ",BEARER_TOKEN " + Q(token) + w.Duck.testHTTP + ");"
	}
	return setup, nil
}

// Scan reads one UTC day from a pinned Iceberg metadata file.
func (w *Worker) Scan(metadata, day string) string {
	a, b, _ := control.Bounds(day)
	return "SELECT * FROM iceberg_scan(" + Q(metadata) + ") WHERE time >= TIMESTAMPTZ_NS " + Q(a.Format("2006-01-02T15:04:05Z")) + " AND time < TIMESTAMPTZ_NS " + Q(b.Format("2006-01-02T15:04:05Z"))
}

// comparisonDuck changes only fresh exact proof commands. Normalization and
// non-comparison work retain the base session; build has its own override.
func (w *Worker) comparisonDuck() DuckDB {
	duck := w.Duck
	duck.Threads = 16
	return duck
}

// buildDuck clones the base session independently of fresh-proof settings.
func (w *Worker) buildDuck() (DuckDB, error) {
	duck := w.Duck
	duck.Threads = w.BuildThreads
	if duck.Threads == 0 {
		duck.Threads = 16
	}
	duck.SortThreads = w.BuildSortThreads
	if duck.SortThreads == 0 {
		duck.SortThreads = 2
	}
	if duck.Threads < 1 || duck.Threads > 256 || duck.SortThreads < 1 || duck.SortThreads > 256 {
		return DuckDB{}, fmt.Errorf("build threads and sort threads must be 1..256")
	}
	return duck, nil
}

// Build materializes the day's expected rows, packs them, and records the
// remote object names. A persisted files.json is reused after a crash. Bootstrap
// and late modes let newer rows replace rows already in the remote snapshot.
func (w *Worker) Build(ctx context.Context, job *control.Job) error {
	duck, e := w.buildDuck()
	if e != nil {
		return e
	}
	manifest := filepath.Join(job.Work, "files.json")
	// A prior build is reusable only after its complete manifest was persisted.
	if b, e := os.ReadFile(manifest); e == nil {
		var manifest struct {
			Files  []string `json:"files"`
			Source string   `json:"source"`
		}
		if e = json.Unmarshal(b, &manifest); e != nil {
			return e
		}
		job.Files = manifest.Files
		job.SourceMetadata = manifest.Source
		return nil
	}
	if job.Mode == "archive" {
		if _, e := os.Stat(filepath.Join(job.Work, normalizedExportName)); errors.Is(e, os.ErrNotExist) {
			return control.ErrExportNeedsReconcile
		} else if e != nil {
			return e
		}
	}
	expected := filepath.Join(job.Work, "expected.parquet")
	setup := ""
	source := "SELECT * EXCLUDE(seq) FROM (" + Typed(filepath.Join(job.Work, normalizedExportName)) + ")"
	if job.Mode == "archive" && w.Bootstrap != nil && job.Day < w.BootstrapBefore {
		job.SourceMetadata = w.BootstrapHead
		setup, e = w.setup()
		if e != nil {
			return e
		}
		metadata, err := w.Bootstrap.ReadFile(job.SourceMetadata)
		if err != nil {
			return err
		}
		var header struct {
			Properties map[string]string `json:"properties"`
		}
		if err = json.Unmarshal(metadata, &header); err != nil {
			return err
		}
		encoding := header.Properties[ValueEncodingProperty]
		if encoding != "" && encoding != ValueEncoding {
			return fmt.Errorf("unsupported bootstrap value encoding %q", encoding)
		}
		bootstrap := w.Scan(job.SourceMetadata, job.Day)
		if encoding == "" {
			// Legacy native float/int/string values remain readable. A decimal
			// without the convention marker must never acquire unsigned meaning.
			bootstrap = "SELECT * REPLACE (CASE WHEN starts_with(variant_typeof(value),'DECIMAL') THEN error('unmarked bootstrap decimal has no source-kind convention') ELSE value END AS value) FROM (" + bootstrap + ")"
		}
		base := "SELECT *,0::BIGINT AS seq FROM (" + bootstrap + ")"
		hot := "SELECT * REPLACE (1::BIGINT AS seq) FROM (" + Typed(filepath.Join(job.Work, normalizedExportName)) + ")"
		source = "SELECT * EXCLUDE(seq,rn) FROM (SELECT *,row_number() OVER (PARTITION BY time,name," + IdentityTags() + " ORDER BY seq DESC) AS rn FROM ((" + base + ") UNION ALL BY NAME (" + hot + "))) WHERE rn=1"
	}
	if job.Mode == "late" {
		records, e := w.Store.LateRecords(job.LateIDs)
		if e != nil {
			return e
		}
		f, e := os.Create(filepath.Join(job.Work, "late.ndjson"))
		if e != nil {
			return e
		}
		enc := json.NewEncoder(f)
		for i, r := range records {
			if e = enc.Encode(struct {
				control.Record
				Seq int `json:"seq"`
			}{r, i + 1}); e != nil {
				f.Close()
				return e
			}
		}
		if e = f.Close(); e != nil {
			return e
		}
		head, e := w.Store.Metadata()
		if e != nil {
			return e
		}
		if head == "" {
			return errors.New("late job has no active remote snapshot")
		}
		setup, e = w.setup()
		if e != nil {
			return e
		}
		source = "SELECT * EXCLUDE(seq,rn) FROM (SELECT *,row_number() OVER (PARTITION BY time,name," + IdentityTags() + " ORDER BY seq DESC) AS rn FROM ((" + w.Scan(head, job.Day) + ") UNION ALL BY NAME (" + Typed(filepath.Join(job.Work, "late.ndjson")) + "))) WHERE rn=1"
		// UNION BY NAME makes the base's seq NULL. Explicitly set it to zero so
		// queued records always win even if null ordering defaults change.
		source = strings.Replace(source, "("+w.Scan(head, job.Day)+")", "(SELECT *,0::BIGINT AS seq FROM ("+w.Scan(head, job.Day)+"))", 1)
	}
	chronological := job.Mode == "archive" && !(w.Bootstrap != nil && job.Day < w.BootstrapBefore)
	if _, e = duck.MaterializeExpected(ctx, source, expected, setup, chronological); e != nil {
		return e
	}
	dayPrefix, e := w.Catalog.DayPrefix(ctx, job.Day)
	if e != nil {
		return e
	}
	locals, _, e := duck.PackExpected(ctx, expected, job.Work, job.ID)
	if e != nil {
		return e
	}
	paths := make([]string, len(locals))
	for i, p := range locals {
		paths[i] = dayPrefix + "/" + filepath.Base(p)
	}
	job.Files = paths
	return writeJSON(manifest, map[string]any{"files": paths, "source": job.SourceMetadata})
}

// Commit uploads the packed files and appends an Iceberg snapshot. A retry
// adopts the snapshot already marked with this job instead of uploading again.
func (w *Worker) Commit(ctx context.Context, job *control.Job) (string, error) {
	// On uncertain commit, inspect the authoritative catalog before re-uploading.
	t, e := w.Catalog.Catalog.LoadTable(ctx, w.Catalog.Identifier())
	if e != nil {
		return "", e
	}
	if t.Metadata().Properties()["sage.last.job"] == job.ID {
		return t.MetadataLocation(), nil
	}
	for _, remote := range job.Files {
		if e = w.Catalog.IO.Upload(ctx, filepath.Join(job.Work, filepath.Base(remote)), remote); e != nil {
			return "", e
		}
	}
	return w.Catalog.Commit(ctx, job)
}

// VerifyReceipt proves published objects still match the COMMITTED hash receipt
// without rematerializing expected.parquet. Used after parked-ROUTED scratch
// cleanup; straight-through DELETING keeps locals and calls Verify instead.
func (w *Worker) VerifyReceipt(ctx context.Context, job *control.Job) (err error) {
	profile := newOperationProfile(job, "verify_receipt", w.Duck)
	defer func() { profile.finish(job.Work, err) }()
	if job.Work == "" {
		return errors.New("job work directory required")
	}
	var receipt struct {
		FileSHA256 map[string]string `json:"file_sha256"`
		Metadata   string            `json:"metadata"`
	}
	if err = profile.measure("load_receipt", func() error {
		data, e := os.ReadFile(filepath.Join(job.Work, "verification-COMMITTED.json"))
		if e != nil {
			return e
		}
		if e = json.Unmarshal(data, &receipt); e != nil {
			return e
		}
		if receipt.FileSHA256 == nil {
			return errors.New("COMMITTED verification receipt missing file_sha256")
		}
		if job.Metadata != "" && receipt.Metadata != "" && receipt.Metadata != job.Metadata {
			return errors.New("COMMITTED verification receipt metadata mismatch")
		}
		return nil
	}); err != nil {
		return err
	}
	if err = profile.measure("remote_digests", func() error {
		if len(receipt.FileSHA256) != len(job.Files) {
			return errors.New("COMMITTED verification receipt file set mismatch")
		}
		for _, remote := range job.Files {
			want, ok := receipt.FileSHA256[remote]
			if !ok || want == "" {
				return fmt.Errorf("COMMITTED verification receipt missing %s", filepath.Base(remote))
			}
			got, e := w.Catalog.IO.DigestObject(ctx, remote)
			if e != nil {
				return e
			}
			if got != want {
				return errors.New("remote object SHA-256 differs from receipt")
			}
		}
		for remote := range receipt.FileSHA256 {
			found := false
			for _, name := range job.Files {
				if name == remote {
					found = true
					break
				}
			}
			if !found {
				return errors.New("COMMITTED verification receipt has unexpected file")
			}
		}
		return nil
	}); err != nil {
		return err
	}
	err = profile.measure("verification_journal", func() error {
		return writeJSON(filepath.Join(job.Work, "verification-"+job.State+".json"), map[string]any{
			"job": job.ID, "day": job.Day, "metadata": job.Metadata, "source_metadata": job.SourceMetadata,
			"source_bucket_id": w.Influx.BucketID, "file_sha256": receipt.FileSHA256,
			"receipt_verified": true, "full_multiset_equal": false, "hint_published": false,
		})
	})
	return err
}

// Verify re-reads the remote objects and proves them against the local expected
// file. The routing hint is published only from COMMITTED, before deletion.
func (w *Worker) Verify(ctx context.Context, job *control.Job) (err error) {
	profile := newOperationProfile(job, "verify", w.Duck)
	defer func() { profile.finish(job.Work, err) }()
	comparison := w.comparisonDuck()
	if err = profile.measure("object_readback", func() error {
		for _, p := range job.Files {
			if e := w.Catalog.IO.VerifyObject(ctx, filepath.Join(job.Work, filepath.Base(p)), p); e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		return err
	}
	setup := ""
	if err = profile.measure("read_setup", func() error { var e error; setup, e = w.setup(); return e }); err != nil {
		return err
	}
	if err = profile.compare(comparison, "exact_comparison", func(duck DuckDB) error {
		return duck.EqualRemote(ctx, filepath.Join(job.Work, "expected.parquet"), w.Scan(job.Metadata, job.Day), setup)
	}); err != nil {
		return err
	}
	if job.State == "COMMITTED" {
		if w.LatestIndex {
			if err = profile.measure("publish_latest_index", func() error { return w.publishLatestIndex(ctx, job, setup) }); err != nil {
				return err
			}
		}
		if err = profile.measure("publish_hint", func() error { return w.Catalog.PublishHint(ctx, job.Metadata) }); err != nil {
			return err
		}
	}
	err = profile.measure("verification_journal", func() error {
		hashes := map[string]string{}
		for _, remote := range job.Files {
			hash, e := digest(filepath.Join(job.Work, filepath.Base(remote)))
			if e != nil {
				return e
			}
			hashes[remote] = hash
		}
		expectedHash, e := digest(filepath.Join(job.Work, "expected.parquet"))
		if e != nil {
			return e
		}
		return writeJSON(filepath.Join(job.Work, "verification-"+job.State+".json"), map[string]any{
			"job": job.ID, "day": job.Day, "metadata": job.Metadata, "source_metadata": job.SourceMetadata,
			"source_bucket_id": w.Influx.BucketID, "file_sha256": hashes, "expected_parquet_sha256": expectedHash,
			"full_multiset_equal": true, "hint_published": job.State == "COMMITTED",
		})
	})
	return err
}

// Delete asks Influx to drop the verified day. The caller has already reverified.
func (w *Worker) Delete(ctx context.Context, job *control.Job) (err error) {
	profile := newOperationProfile(job, "delete", w.Duck)
	defer func() { profile.finish(job.Work, err) }()
	if err = profile.measure("source_validation", func() error { return w.Influx.ValidateSource(ctx) }); err != nil {
		return err
	}
	err = profile.measure("delete_request", func() error { return w.Influx.Delete(ctx, job.Day) })
	return err
}

// ConfirmEmpty queries the day again and accepts only a zero-row result.
func (w *Worker) ConfirmEmpty(ctx context.Context, job *control.Job) error {
	path := filepath.Join(job.Work, "after-delete.parquet")
	if e := w.Influx.Query(ctx, job.Day, path); e != nil {
		return e
	}
	reader, e := file.OpenParquetFile(path, false)
	if e != nil {
		return e
	}
	defer reader.Close()
	// An empty result is still a Parquet file with a footer, so size is not a row count.
	if reader.NumRows() != 0 {
		return errors.New("Influx day is not empty after deletion")
	}
	return nil
}
