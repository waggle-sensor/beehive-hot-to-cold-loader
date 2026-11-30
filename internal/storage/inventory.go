// inventory.go measures local state-directory usage and the current Iceberg
// snapshot's published data-file size. It does not walk the Pelican prefix.
package storage

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// StateKinds is the closed set of state-directory usage labels.
var StateKinds = []string{"staging", "journal", "catalog", "other"}

// DirectoryUsage is regular-file bytes and count for one state kind.
type DirectoryUsage struct {
	Bytes, Objects int64
}

// StateInventory is usage by kind. WalkStateDirectory always fills every StateKinds entry.
type StateInventory map[string]DirectoryUsage

// CatalogInventory is the current snapshot's published data-file totals.
// Present is false when the managed table does not exist yet.
type CatalogInventory struct {
	Bytes, Objects int64
	Present        bool
}

// ClassifyStatePath maps a path relative to --state onto a StateKinds label.
// jobs/ is staging; root control.db* is journal; root catalog.db* is catalog.
func ClassifyStatePath(rel string) string {
	rel = filepath.ToSlash(rel)
	if rel == "jobs" || strings.HasPrefix(rel, "jobs/") {
		return "staging"
	}
	if !strings.Contains(rel, "/") {
		switch {
		case strings.HasPrefix(rel, "control.db"):
			return "journal"
		case strings.HasPrefix(rel, "catalog.db"):
			return "catalog"
		}
	}
	return "other"
}

// WalkStateDirectory sums regular files under root. Directories and non-regular
// entries are omitted. ctx cancellation is checked per entry.
func WalkStateDirectory(ctx context.Context, root string) (StateInventory, error) {
	inv := StateInventory{}
	for _, kind := range StateKinds {
		inv[kind] = DirectoryUsage{}
	}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		kind := ClassifyStatePath(rel)
		usage := inv[kind]
		usage.Bytes += info.Size()
		usage.Objects++
		inv[kind] = usage
		return nil
	})
	if err != nil {
		return nil, err
	}
	return inv, nil
}

// CurrentSnapshotInventory reports catalog-believed published size for the
// current snapshot only. It prefers snapshot summary totals, then sums
// FileSizeBytes on live data-file entries. It does not HEAD/GET data files.
// ErrNoSuchTable is not an error: Present stays false.
func (c *Catalog) CurrentSnapshotInventory(ctx context.Context) (CatalogInventory, error) {
	if c == nil {
		return CatalogInventory{}, nil
	}
	if err := ctx.Err(); err != nil {
		return CatalogInventory{}, err
	}
	t, err := c.Catalog.LoadTable(ctx, c.Identifier())
	if err != nil {
		if errors.Is(err, catalog.ErrNoSuchTable) {
			return CatalogInventory{}, nil
		}
		return CatalogInventory{}, err
	}
	snapshot := t.CurrentSnapshot()
	if snapshot == nil {
		return CatalogInventory{Present: true}, nil
	}
	if inv, ok := catalogInventoryFromSummary(snapshot.Summary); ok {
		inv.Present = true
		return inv, nil
	}
	inv, err := catalogInventoryFromSnapshot(snapshot, c.IO)
	if err != nil {
		return CatalogInventory{}, err
	}
	inv.Present = true
	return inv, nil
}

// catalogInventoryFromSummary uses total-files-size and total-data-files when both parse.
func catalogInventoryFromSummary(summary *table.Summary) (CatalogInventory, bool) {
	if summary == nil || summary.Properties == nil {
		return CatalogInventory{}, false
	}
	bytes, okBytes := parseNonNegative(summary.Properties["total-files-size"])
	objects, okObjects := parseNonNegative(summary.Properties["total-data-files"])
	if !okBytes || !okObjects {
		return CatalogInventory{}, false
	}
	return CatalogInventory{Bytes: bytes, Objects: objects}, true
}

// catalogInventoryFromSnapshot sums FileSizeBytes for current data-file entries.
func catalogInventoryFromSnapshot(snapshot *table.Snapshot, io iceio.IO) (CatalogInventory, error) {
	if snapshot == nil {
		return CatalogInventory{}, nil
	}
	manifests, err := snapshot.Manifests(io)
	if err != nil {
		return CatalogInventory{}, err
	}
	var inv CatalogInventory
	for _, manifest := range manifests {
		if manifest.ManifestContent() != iceberg.ManifestContentData {
			continue
		}
		entries, err := manifest.FetchEntries(io, true)
		if err != nil {
			return CatalogInventory{}, err
		}
		for _, entry := range entries {
			includePublishedDataFile(&inv, entry.DataFile())
		}
	}
	return inv, nil
}

// includePublishedDataFile adds one current-snapshot data file. Delete files are omitted.
func includePublishedDataFile(inv *CatalogInventory, file iceberg.DataFile) {
	if file == nil || file.ContentType() != iceberg.EntryContentData {
		return
	}
	inv.Bytes += file.FileSizeBytes()
	inv.Objects++
}

func parseNonNegative(text string) (int64, bool) {
	if text == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}
