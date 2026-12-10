// latest_index.go publishes an optional Parquet index for each verified snapshot that helps queries find the most recent observation for a given key.
package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"beehive-hot-to-cold-loader/internal/control"
	"github.com/apache/arrow-go/v18/parquet/file"
)

const latestIndexVersion = "1"

var metadataStemPattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,128}$`)

// indexObject derives the sibling object's name from an immutable metadata file.
func (c *Catalog) indexObject(metadata string) (string, error) {
	prefix := c.Location() + "/metadata/"
	stem, ok := strings.CutPrefix(metadata, prefix)
	stem, suffix := strings.CutSuffix(stem, ".metadata.json")
	if !ok || !suffix || !metadataStemPattern.MatchString(stem) || strings.Contains(stem, "..") {
		return "", errors.New("invalid latest index snapshot location")
	}
	return c.Lakehouse + "/indexes/" + c.IO.Table.Name() + "/" + c.IO.Table.Namespace() + "-" + stem + ".parquet", nil
}

// indexIO isolates index reads and writes from the Iceberg table's object client.
func (c *Catalog) indexIO() *Pelican {
	p := *c.IO
	p.Table = TableIdentity{namespace: "indexes", name: p.Table.Name()}
	p.Prefix += "/indexes/" + p.Table.Name()
	return &p
}

// checkIndexHeader rejects an index for different snapshot metadata or coverage.
func checkIndexHeader(data []byte, metadata, start, end string) error {
	reader, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer reader.Close()
	header := reader.MetaData().KeyValueMetadata()
	for key, want := range map[string]string{
		"sage_index_version": latestIndexVersion, "sage_iceberg_metadata": metadata,
		"sage_coverage_start": start, "sage_coverage_end": end,
	} {
		if actual := header.FindValue(key); actual == nil || *actual != want {
			return fmt.Errorf("index header %s does not match", key)
		}
	}
	return nil
}

// publishLatestIndex reuses the active index when available. The first
// publication backfills the active history. A late job replaces its entire day.
func (w *Worker) publishLatestIndex(ctx context.Context, job *control.Job, setup string) error {
	previous, start, frontier, err := w.Store.ArchiveBounds()
	if err != nil {
		return err
	}
	day, nextDay, err := control.Bounds(job.Day)
	if err != nil {
		return err
	}
	end := frontier
	switch {
	case job.Mode == "archive" && day.Equal(frontier):
		end = nextDay
	case job.Mode == "late" && !day.Before(start) && day.Before(frontier):
	default:
		return errors.New("latest index day is outside the job's archive bounds")
	}
	startDate, previousEnd, endDate := start.Format(time.DateOnly), frontier.Format(time.DateOnly), end.Format(time.DateOnly)
	target, err := w.Catalog.indexObject(job.Metadata)
	if err != nil {
		return err
	}
	objects := w.Catalog.indexIO()
	data, err := objects.readFile(ctx, target)
	if err == nil {
		return checkIndexHeader(data, job.Metadata, startDate, endDate)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	presence := dayPresence(Parquet([]string{filepath.Join(job.Work, "expected.parquet")}),
		"time >= TIMESTAMPTZ_NS "+Q(job.Day+"T00:00:00Z")+
			" AND time < TIMESTAMPTZ_NS "+Q(nextDay.Format(time.DateOnly)+"T00:00:00Z"))
	if start.Before(frontier) {
		parent, err := w.Catalog.indexObject(previous)
		if err != nil {
			return err
		}
		data, err := objects.readFile(ctx, parent)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// The pinned active snapshot covers the existing cold range.
			history := dayPresence("SELECT * FROM iceberg_scan("+Q(previous)+")",
				"time >= TIMESTAMPTZ_NS "+Q(startDate+"T00:00:00Z")+
					" AND time < TIMESTAMPTZ_NS "+Q(previousEnd+"T00:00:00Z")+
					" AND CAST(time AS DATE) <> DATE "+Q(job.Day))
			presence += " UNION ALL " + history
		case err != nil:
			return err
		default:
			if err = checkIndexHeader(data, previous, startDate, previousEnd); err != nil {
				return err
			}
			local := filepath.Join(job.Work, "previous-latest-index.parquet")
			if err = os.WriteFile(local, data, 0600); err != nil {
				return err
			}
			presence += " UNION ALL SELECT vsn,name,sensor,day FROM (" +
				"SELECT vsn,name,sensor,unnest(days) AS day FROM (" + Parquet([]string{local}) +
				")) WHERE day <> DATE " + Q(job.Day)
		}
	}

	output := filepath.Join(job.Work, "latest-index.parquet")
	if err = w.Duck.writeLatestIndex(ctx, setup, presence, output, job.Metadata, startDate, endDate); err != nil {
		return err
	}
	return objects.Upload(ctx, output, target)
}

// dayPresence projects only the columns that determine membership.
func dayPresence(source, condition string) string {
	return "SELECT DISTINCT vsn,name,meta['sensor'] AS sensor,CAST(time AS DATE) AS day FROM (" +
		source + ") WHERE " + condition + " AND vsn <> '' AND name <> '' AND meta['sensor'] <> ''"
}

// writeLatestIndex writes ordered, grouped UTC dates and the snapshot binding.
func (d DuckDB) writeLatestIndex(ctx context.Context, setup, presence, output, metadata, start, end string) error {
	query := `
COPY (
    SELECT vsn,name,sensor,list(day ORDER BY day DESC) AS days
    FROM (` + presence + `) GROUP BY vsn,name,sensor ORDER BY vsn,name,sensor
) TO ` + Q(output) + ` (FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {
    sage_index_version: ` + Q(latestIndexVersion) + `,
    sage_iceberg_metadata: ` + Q(metadata) + `,
    sage_coverage_start: ` + Q(start) + `,
    sage_coverage_end: ` + Q(end) + `
});
`
	_, err := d.Run(ctx, setup+query)
	return err
}
