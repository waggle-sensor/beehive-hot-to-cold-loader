package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func TestWalkStateDirectoryKinds(t *testing.T) {
	root := t.TempDir()
	write := func(rel, body string) {
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("jobs/2025-03-01/part.parquet", "staging-bytes")
	write("jobs/nested/dir/x", "more")
	write("control.db", "journal")
	write("control.db-wal", "wal")
	write("control.db-shm", "shm")
	write("catalog.db", "catalog")
	write("catalog.db-wal", "cwal")
	write("writer.lock", "lock")
	write("notes.txt", "other")
	if err := os.Mkdir(filepath.Join(root, "empty"), 0700); err != nil {
		t.Fatal(err)
	}

	got, err := WalkStateDirectory(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]DirectoryUsage{
		"staging": {Bytes: 17, Objects: 2},
		"journal": {Bytes: 13, Objects: 3},
		"catalog": {Bytes: 11, Objects: 2},
		"other":   {Bytes: 9, Objects: 2},
	}
	for _, kind := range StateKinds {
		if got[kind] != want[kind] {
			t.Errorf("%s: got %+v want %+v", kind, got[kind], want[kind])
		}
	}
}

func TestClassifyStatePath(t *testing.T) {
	cases := map[string]string{
		"jobs/a":            "staging",
		"jobs":              "staging",
		"control.db":        "journal",
		"control.db-wal":    "journal",
		"catalog.db-shm":    "catalog",
		"writer.lock":       "other",
		"nested/control.db": "other",
		"jobs/control.db":   "staging",
	}
	for rel, kind := range cases {
		if got := ClassifyStatePath(rel); got != kind {
			t.Errorf("%s: got %s want %s", rel, got, kind)
		}
	}
}

func TestCatalogInventoryFromSummary(t *testing.T) {
	inv, ok := catalogInventoryFromSummary(&table.Summary{Properties: iceberg.Properties{
		"total-files-size": "1024",
		"total-data-files": "3",
	}})
	if !ok || inv.Bytes != 1024 || inv.Objects != 3 {
		t.Fatal(inv, ok)
	}
	if _, ok := catalogInventoryFromSummary(&table.Summary{Properties: iceberg.Properties{"total-files-size": "1024"}}); ok {
		t.Fatal("partial summary")
	}
	if _, ok := catalogInventoryFromSummary(&table.Summary{Properties: iceberg.Properties{
		"total-files-size": "-1",
		"total-data-files": "1",
	}}); ok {
		t.Fatal("negative size")
	}
	zero, ok := catalogInventoryFromSummary(&table.Summary{Properties: iceberg.Properties{
		"total-files-size": "0",
		"total-data-files": "0",
	}})
	if !ok || zero.Bytes != 0 || zero.Objects != 0 {
		t.Fatal(zero, ok)
	}
}

func TestCatalogInventoryFileSizeBytes(t *testing.T) {
	var inv CatalogInventory
	includePublishedDataFile(&inv, testDataFile(t, iceberg.EntryContentData, 100))
	includePublishedDataFile(&inv, testDataFile(t, iceberg.EntryContentData, 50))
	includePublishedDataFile(&inv, testDataFile(t, iceberg.EntryContentPosDeletes, 999))
	if inv.Bytes != 150 || inv.Objects != 2 {
		t.Fatal(inv)
	}
}

func TestCurrentSnapshotInventoryEmptyTable(t *testing.T) {
	p, root := mockPelican(t)
	ctx := context.Background()
	c, err := OpenCatalog(ctx, filepath.Join(root, "catalog.db"), p.Base.String(), p)
	if err != nil {
		t.Fatal(err)
	}
	defer c.DB.Close()
	missing, err := c.CurrentSnapshotInventory(ctx)
	if err != nil || missing.Present || missing.Bytes != 0 || missing.Objects != 0 {
		t.Fatal(missing, err)
	}
	if err = c.Init(ctx); err != nil {
		t.Fatal(err)
	}
	empty, err := c.CurrentSnapshotInventory(ctx)
	if err != nil || !empty.Present || empty.Bytes != 0 || empty.Objects != 0 {
		t.Fatal(empty, err)
	}
}

func testDataFile(t *testing.T, content iceberg.ManifestEntryContent, size int64) iceberg.DataFile {
	t.Helper()
	builder, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), content, "https://origin/sage/cold/lakehouse/sage/observations/data/f.parquet", iceberg.ParquetFile, nil, nil, nil, 1, size)
	if err != nil {
		t.Fatal(err)
	}
	return builder.Build()
}
