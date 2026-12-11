// Reconciliation retry checkpoints record the exact staged inputs that can be
// reused under the same durable job fence after a transient Flux failure.
package storage

import (
	"context"
	"errors"
	"fmt"
	"os"

	"beehive-hot-to-cold-loader/internal/control"
)

type reconciliationInputs struct {
	raw, normalized, stats string
	checkpoint             control.ReconcileCheckpoint
	normalizationComplete  bool
}

// validate checks the raw export before retrying. A missing or changed
// normalized artifact can be regenerated from the verified raw export.
func (i *reconciliationInputs) validate(checkpoint control.ReconcileCheckpoint) error {
	rawSHA, err := digest(i.raw)
	if err != nil {
		return fmt.Errorf("read raw export for reconciliation retry: %w", err)
	}
	if rawSHA != checkpoint.RawSHA256 {
		return errors.New("raw export checksum changed before reconciliation retry")
	}
	i.checkpoint.RawSHA256 = rawSHA
	if checkpoint.NormalizedSHA256 != "" {
		normalizedSHA, err := digest(i.normalized)
		_, statsErr := os.Stat(i.stats)
		if err == nil && statsErr == nil && normalizedSHA == checkpoint.NormalizedSHA256 {
			i.checkpoint.NormalizedSHA256 = normalizedSHA
			i.normalizationComplete = true
		}
	}
	return nil
}

func (i *reconciliationInputs) normalize(ctx context.Context, duck DuckDB) error {
	if i.normalizationComplete {
		return nil
	}
	stats, err := duck.DeduplicateExport(ctx, i.raw, i.normalized)
	if err != nil {
		return err
	}
	if err := writeJSON(i.stats, stats); err != nil {
		return err
	}
	i.normalizationComplete = true
	return nil
}

// save records completed inputs in the job. The runner persists it together
// with EXPORTED, so a restart observes either the old job or the whole update.
func (i *reconciliationInputs) save(job *control.Job) error {
	if i.checkpoint.RawSHA256 == "" {
		rawSHA, err := digest(i.raw)
		if err != nil {
			return err
		}
		i.checkpoint.RawSHA256 = rawSHA
	}
	if i.normalizationComplete && i.checkpoint.NormalizedSHA256 == "" {
		// The verified raw export remains reusable if this optional input is gone.
		i.checkpoint.NormalizedSHA256, _ = digest(i.normalized)
	}
	job.ReconcileRetry = &i.checkpoint
	return nil
}
