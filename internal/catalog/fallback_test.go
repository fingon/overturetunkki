//nolint:goconst // Test literals stay readable.
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"gotest.tools/v3/assert"
)

type fakeFooterReader struct {
	mu      sync.Mutex
	calls   map[string]int
	columns []string
	err     error
	// override changes the footer of hrefs containing the key.
	override map[string]func(*Footer)
}

func (reader *fakeFooterReader) ReadFooter(_ context.Context, href string) (Footer, error) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	reader.calls[href]++
	if reader.err != nil {
		return Footer{}, reader.err
	}
	footer := Footer{
		RowCount: 100, RowGroupCount: 2, BBox: [4]float64{-10, -5, 10, 5},
		Columns: append([]string(nil), reader.columns...), GeoParquetVersion: supportedGeoParquet, PrimaryGeometry: stacPrimaryGeometry,
	}
	for key, change := range reader.override {
		if strings.Contains(href, key) {
			change(&footer)
		}
	}
	return footer, nil
}

func (reader *fakeFooterReader) totalCalls() int {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	total := 0
	for _, count := range reader.calls {
		total += count
	}
	return total
}

func fixtureColumns(t *testing.T) []string {
	t.Helper()
	var collection collectionDocument
	assert.NilError(t, json.Unmarshal(fixtureFile(t, filepath.Join(fixtureRelease, "places", "place", "collection.json")), &collection))
	columns := make([]string, 0, len(collection.TableColumns))
	for _, column := range collection.TableColumns {
		columns = append(columns, column.Name)
	}
	return columns
}

func listingXML(keys ...string) []byte {
	contents := make([]string, 0, len(keys))
	for index, key := range keys {
		contents = append(contents, fmt.Sprintf("<Contents><Key>%s</Key><Size>%d</Size></Contents>", key, 1000+index))
	}
	return []byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>` +
		strings.Join(contents, "") + "</ListBucketResult>")
}

func TestRefreshFallsBackToAssetsWhenReleaseIsGone(t *testing.T) {
	prefix := strings.TrimPrefix(placesAssetPrefix(fixtureRelease), "/")
	validKeys := []string{prefix + "part-00001-b-c000.zstd.parquet", prefix + "part-00000-a-c000.zstd.parquet", prefix + "_SUCCESS"}
	cases := []struct {
		name     string
		keys     []string
		noReader bool
		readErr  error
		override map[string]func(*Footer)
		wantErr  string
	}{
		{name: "lists and reads footers", keys: validKeys},
		{name: "without footer reader", keys: validKeys, noReader: true, wantErr: "410"},
		{name: "footer failure", keys: validKeys, readErr: errors.New("footer boom"), wantErr: "footer boom"},
		{name: "empty listing", keys: []string{prefix + "_SUCCESS"}, wantErr: "no places partitions"},
		{name: "key outside prefix", keys: []string{prefix + "nested/part-00000-a-c000.zstd.parquet"}, wantErr: "outside the places prefix"},
		{name: "repeated partition", keys: []string{prefix + "part-00000-a-c000.zstd.parquet", prefix + "part-00000-b-c000.zstd.parquet"}, wantErr: "repeats partition"},
		{
			name: "schema disagreement", keys: validKeys, wantErr: "disagree on schema",
			override: map[string]func(*Footer){"part-00001": func(footer *Footer) { footer.Columns = footer.Columns[1:] }},
		},
		{
			name: "invalid bbox", keys: validKeys, wantErr: "bbox",
			override: map[string]func(*Footer){"part-00001": func(footer *Footer) { footer.BBox = [4]float64{0, -95, 1, 1} }},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			fixture := newCatalogFixtureServer(t)
			fixture.mu.Lock()
			fixture.bodies["/"] = listingXML(test.keys...)
			fixture.mu.Unlock()
			fixture.setStatus("/"+fixtureRelease+"/catalog.json", http.StatusGone)
			reader := &fakeFooterReader{calls: make(map[string]int), columns: fixtureColumns(t), err: test.readErr, override: test.override}
			options := fixture.options()
			options.AssetHost = options.CatalogHost
			if !test.noReader {
				options.FooterReader = reader
			}
			manager, err := New(options)
			assert.NilError(t, err)
			if err != nil {
				return
			}
			snapshot, err := manager.Refresh(context.Background())
			if test.wantErr != "" {
				assert.ErrorContains(t, err, test.wantErr)
				return
			}
			assert.NilError(t, err)
			assert.Equal(t, snapshot.Release, fixtureRelease)
			assert.Assert(t, strings.HasPrefix(snapshot.CatalogVersion, fixtureRelease+"+"))
			assert.Equal(t, len(snapshot.Manifest), 2)
			first := snapshot.Manifest[0]
			assert.Equal(t, first.PartitionID, "00000")
			assert.Equal(t, first.SizeBytes, int64(1001))
			assert.Equal(t, first.RowCount, int64(100))
			assetURL, err := url.Parse(first.Href)
			assert.NilError(t, err)
			assert.Equal(t, assetURL.Host, options.AssetHost)
			assert.Equal(t, reader.totalCalls(), 2)

			again, err := manager.Refresh(context.Background())
			assert.NilError(t, err)
			assert.Equal(t, again.CatalogVersion, snapshot.CatalogVersion)
			assert.Equal(t, reader.totalCalls(), 2)
		})
	}
}
