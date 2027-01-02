package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/fingon/overturetunkki/internal/catalog"
	"github.com/fingon/overturetunkki/internal/rowgroups"
)

const (
	footerColumnsSQL  = "SELECT * FROM read_parquet(?) LIMIT 0"
	footerGeoSQL      = "SELECT decode(value) FROM parquet_kv_metadata(?) WHERE decode(key) = 'geo'"
	geoParquetMetaKey = "geo"
)

// footerReader reads catalog metadata from Parquet footers through the tile
// DuckDB pool, whose file cache then already holds the footers for builds.
type footerReader struct {
	// databases is set once the tile provider exists, before the catalog
	// observer starts.
	databases *databasePool
}

type geoParquetMetadata struct {
	Version       string `json:"version"`
	PrimaryColumn string `json:"primary_column"` //nolint:tagliatelle // GeoParquet defines this name.
}

func (reader *footerReader) ReadFooter(ctx context.Context, href string) (footer catalog.Footer, err error) {
	if reader.databases == nil {
		return catalog.Footer{}, errors.New("read footer: DuckDB pool is not available")
	}
	started := time.Now()
	lease, err := reader.databases.acquire(ctx)
	if err != nil {
		return catalog.Footer{}, err
	}
	defer func() { err = errors.Join(err, lease.finish(err)) }()
	groups, err := rowgroups.Fetch(ctx, lease.connection, href)
	if err != nil {
		return catalog.Footer{}, err
	}
	footer, err = footerFromGroups(groups)
	if err != nil {
		return catalog.Footer{}, err
	}
	if footer.Columns, err = footerColumns(ctx, lease.connection, href); err != nil {
		return catalog.Footer{}, err
	}
	var encodedGeo string
	if err := lease.connection.QueryRowContext(ctx, footerGeoSQL, href).Scan(&encodedGeo); err != nil {
		return catalog.Footer{}, fmt.Errorf("read %s footer metadata: %w", geoParquetMetaKey, err)
	}
	var geo geoParquetMetadata
	if err := json.Unmarshal([]byte(encodedGeo), &geo); err != nil {
		return catalog.Footer{}, fmt.Errorf("decode %s footer metadata: %w", geoParquetMetaKey, err)
	}
	footer.GeoParquetVersion, footer.PrimaryGeometry = geo.Version, geo.PrimaryColumn
	slog.Debug("asset footer read", "href", href, "row_groups", footer.RowGroupCount, "elapsed_ms", time.Since(started).Milliseconds())
	return footer, nil
}

func footerFromGroups(groups []rowgroups.Group) (catalog.Footer, error) {
	if len(groups) == 0 {
		return catalog.Footer{}, errors.New("footer has no row groups")
	}
	footer := catalog.Footer{
		RowGroupCount: int64(len(groups)),
		BBox:          [4]float64{math.Inf(1), math.Inf(1), math.Inf(-1), math.Inf(-1)},
	}
	for _, group := range groups {
		if !group.Bounded {
			return catalog.Footer{}, errors.New("footer lacks bbox statistics")
		}
		footer.RowCount += group.Rows
		footer.BBox[0] = min(footer.BBox[0], group.WestDeg)
		footer.BBox[1] = min(footer.BBox[1], group.SouthDeg)
		footer.BBox[2] = max(footer.BBox[2], group.EastDeg)
		footer.BBox[3] = max(footer.BBox[3], group.NorthDeg)
	}
	return footer, nil
}

func footerColumns(ctx context.Context, connection *sql.Conn, href string) (columns []string, err error) {
	rows, err := connection.QueryContext(ctx, footerColumnsSQL, href)
	if err != nil {
		return nil, fmt.Errorf("read footer schema: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	if columns, err = rows.Columns(); err != nil {
		return nil, fmt.Errorf("read footer columns: %w", err)
	}
	return columns, nil
}
