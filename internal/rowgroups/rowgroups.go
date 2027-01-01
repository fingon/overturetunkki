// Package rowgroups bounds tile row counts from Parquet row-group statistics.
//
//nolint:tagliatelle // Persisted records use the documented snake_case schema.
package rowgroups

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/fingon/overturetunkki/internal/tilequery"
)

// Group is one row group. Edges cover every source bbox in the group and are
// meaningful only when Bounded is set.
type Group struct {
	Rows     int64   `json:"rows"`
	Bounded  bool    `json:"bounded"`
	WestDeg  float64 `json:"west_deg"`
	SouthDeg float64 `json:"south_deg"`
	EastDeg  float64 `json:"east_deg"`
	NorthDeg float64 `json:"north_deg"`
}

// Estimate bounds the number of rows in a square.
type Estimate struct {
	MinRows int64
	MaxRows int64
}

func (estimate *Estimate) Add(square tilequery.Square, groups []Group) {
	bounds := square.Bounds()
	for _, group := range groups {
		if group.inside(bounds) {
			estimate.MinRows += group.Rows
		}
		if group.intersects(square, bounds) {
			estimate.MaxRows += group.Rows
		}
	}
}

func (group Group) inside(bounds tilequery.Rect) bool {
	return group.Bounded &&
		group.WestDeg > bounds.WestDeg && group.EastDeg < bounds.EastDeg &&
		group.SouthDeg > bounds.SouthDeg && group.NorthDeg < bounds.NorthDeg
}

func (group Group) intersects(square tilequery.Square, bounds tilequery.Rect) bool {
	if !group.Bounded {
		return true
	}
	if group.NorthDeg < bounds.SouthDeg || group.SouthDeg > bounds.NorthDeg {
		return false
	}
	// Longitude +180 belongs to the first column.
	return group.EastDeg >= bounds.WestDeg && group.WestDeg <= bounds.EastDeg ||
		square.X == 0 && group.EastDeg >= tilequery.MaxLongitudeDeg
}

// Minimum and maximum cover both bbox edges, so wrapped or reversed boxes widen
// the group instead of producing a false containment proof.
const fetchSQL = `
WITH metadata AS (
    SELECT row_group_id, row_group_num_rows, path_in_schema, stats_null_count, type,
        coalesce(stats_min_value, stats_min) AS minimum,
        coalesce(stats_max_value, stats_max) AS maximum
    FROM parquet_metadata(?)
), statistics AS (
    SELECT row_group_id, row_group_num_rows, path_in_schema, stats_null_count,
        CASE WHEN type = 'FLOAT' THEN CAST(TRY_CAST(minimum AS FLOAT) AS DOUBLE) ELSE TRY_CAST(minimum AS DOUBLE) END AS minimum,
        CASE WHEN type = 'FLOAT' THEN CAST(TRY_CAST(maximum AS FLOAT) AS DOUBLE) ELSE TRY_CAST(maximum AS DOUBLE) END AS maximum
    FROM metadata
)
SELECT max(row_group_num_rows),
    count(*) FILTER (path_in_schema IN ('bbox, xmin', 'bbox, xmax', 'bbox, ymin', 'bbox, ymax')
        AND stats_null_count = 0 AND isfinite(minimum) AND isfinite(maximum)) = 4,
    min(minimum) FILTER (path_in_schema IN ('bbox, xmin', 'bbox, xmax')),
    min(minimum) FILTER (path_in_schema IN ('bbox, ymin', 'bbox, ymax')),
    max(maximum) FILTER (path_in_schema IN ('bbox, xmin', 'bbox, xmax')),
    max(maximum) FILTER (path_in_schema IN ('bbox, ymin', 'bbox, ymax'))
FROM statistics
GROUP BY row_group_id
ORDER BY row_group_id`

// Fetch reads only the Parquet footer of source.
func Fetch(ctx context.Context, conn *sql.Conn, source string) (groups []Group, err error) {
	if conn == nil {
		return nil, errors.New("fetch row groups: DuckDB connection is nil")
	}
	rows, err := conn.QueryContext(ctx, fetchSQL, source)
	if err != nil {
		return nil, fmt.Errorf("fetch row groups: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var group Group
		var west, south, east, north sql.NullFloat64
		if err := rows.Scan(&group.Rows, &group.Bounded, &west, &south, &east, &north); err != nil {
			return nil, fmt.Errorf("read row group: %w", err)
		}
		if group.Bounded {
			group.WestDeg, group.SouthDeg, group.EastDeg, group.NorthDeg = west.Float64, south.Float64, east.Float64, north.Float64
		}
		groups = append(groups, group)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read row groups: %w", err)
	}
	return groups, nil
}
