package app

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/fingon/overturetunkki/internal/catalog"
	"github.com/fingon/overturetunkki/internal/rowgroups"
	"gotest.tools/v3/assert"
)

func TestFooterFromGroups(t *testing.T) {
	cases := []struct {
		name    string
		groups  []rowgroups.Group
		want    catalog.Footer
		wantErr string
	}{
		{name: "no groups", wantErr: "no row groups"},
		{name: "unbounded group", groups: []rowgroups.Group{{Rows: 1}}, wantErr: "bbox statistics"},
		{
			name: "union of groups",
			groups: []rowgroups.Group{
				{Rows: 2, Bounded: true, WestDeg: -1, SouthDeg: 0, EastDeg: 1, NorthDeg: 2},
				{Rows: 3, Bounded: true, WestDeg: 0, SouthDeg: -4, EastDeg: 5, NorthDeg: 1},
			},
			want: catalog.Footer{RowCount: 5, RowGroupCount: 2, BBox: [4]float64{-1, -4, 5, 2}},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			footer, err := footerFromGroups(test.groups)
			if test.wantErr != "" {
				assert.ErrorContains(t, err, test.wantErr)
				return
			}
			assert.NilError(t, err)
			assert.DeepEqual(t, footer, test.want)
		})
	}
}

func TestFooterReaderReadsGeoParquetFooter(t *testing.T) {
	provider := newTestTileProvider(t)
	provider.databases.extensionDirectory = os.Getenv(duckdbExtensionDirectoryEnv)
	if provider.databases.extensionDirectory == "" {
		t.Skip("make test supplies pinned extensions")
	}
	source, err := filepath.Abs(filepath.Join("..", "..", "integration", "testdata", "helsinki.parquet"))
	assert.NilError(t, err)

	_, err = (&footerReader{}).ReadFooter(t.Context(), source)
	assert.ErrorContains(t, err, "not available")

	footer, err := (&footerReader{databases: &provider.databases}).ReadFooter(t.Context(), source)
	assert.NilError(t, err)
	assert.Assert(t, footer.GeoParquetVersion != "")
	assert.Equal(t, footer.PrimaryGeometry, "geometry")
	assert.Assert(t, footer.RowCount > 0)
	assert.Assert(t, footer.RowGroupCount > 0)
	assert.Assert(t, len(footer.Columns) > 0)
	assert.Assert(t, footer.BBox[0] <= footer.BBox[2] && footer.BBox[1] <= footer.BBox[3])
}
