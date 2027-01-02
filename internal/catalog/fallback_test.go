//nolint:goconst // Test literals stay readable.
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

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

func TestFallbackValidationIsCachedAndRenewedOnDemand(t *testing.T) {
	prefix := strings.TrimPrefix(placesAssetPrefix(fixtureRelease), "/")
	fixture := newCatalogFixtureServer(t)
	fixture.mu.Lock()
	fixture.bodies["/"] = listingXML(prefix+"part-00000-a-c000.zstd.parquet", prefix+"part-00001-b-c000.zstd.parquet")
	fixture.mu.Unlock()
	fixture.setStatus("/"+fixtureRelease+"/catalog.json", http.StatusGone)
	clock := &testClock{now: time.Unix(1_800_000_000, 0)}
	directory := t.TempDir()
	newManager := func() *Manager {
		options := fixture.options()
		options.AssetHost = options.CatalogHost
		options.FooterReader = &fakeFooterReader{calls: make(map[string]int), columns: fixtureColumns(t)}
		options.FallbackCacheDirectory = directory
		options.Now = clock.Now
		manager, err := New(options)
		assert.NilError(t, err)
		return manager
	}
	manager := newManager()
	idle := withIdleCheck(context.Background())
	demanded := context.Background()
	listings := func() int {
		total, _ := fixture.requestCounts("/")
		return total
	}
	var validatedAt, failedAt time.Time

	steps := []struct {
		name         string
		advance      time.Duration
		ctx          context.Context
		restart      bool
		listingFails bool
		corrupt      bool
		wantListings int
		revalidated  bool
		// retrying expects the renewal time of the last failed renewal
		// instead of that of the last validation.
		retrying bool
	}{
		{name: "cold validation", ctx: idle, wantListings: 1, revalidated: true},
		{name: "fresh on demand", advance: 23 * time.Hour, ctx: demanded, wantListings: 1},
		{name: "stale while idle", advance: 2 * time.Hour, ctx: idle, wantListings: 1},
		{name: "restart reuses disk", restart: true, ctx: idle, wantListings: 1},
		{name: "failed renewal keeps cache", ctx: demanded, listingFails: true, wantListings: 2, retrying: true},
		{name: "retry spaced after failure", advance: time.Minute, ctx: demanded, wantListings: 2, retrying: true},
		{name: "renewal after retry delay", advance: fallbackRenewRetry, ctx: demanded, wantListings: 3, revalidated: true},
		{name: "expired while idle", advance: fallbackExpiry, ctx: idle, wantListings: 4, revalidated: true},
		{name: "corrupt record", restart: true, corrupt: true, ctx: idle, wantListings: 5, revalidated: true},
	}
	var catalogVersion string
	for _, step := range steps {
		clock.Advance(step.advance)
		if step.corrupt {
			assert.NilError(t, os.WriteFile(filepath.Join(directory, fallbackRecordFile), []byte("{"), 0o600))
		}
		if step.restart {
			manager = newManager()
		}
		status := 0
		if step.listingFails {
			status = http.StatusServiceUnavailable
		}
		fixture.setStatus("/", status)
		snapshot, err := manager.Refresh(step.ctx)
		assert.NilError(t, err, step.name)
		if step.revalidated {
			validatedAt = clock.Now()
		}
		if step.listingFails {
			failedAt = clock.Now()
		}
		assert.Equal(t, listings(), step.wantListings, step.name)
		if catalogVersion == "" {
			catalogVersion = snapshot.CatalogVersion
		}
		assert.Equal(t, snapshot.CatalogVersion, catalogVersion, step.name)
		wantRenewAt := validatedAt.Add(fallbackRenewAfter)
		if step.retrying {
			wantRenewAt = failedAt.Add(fallbackRenewRetry)
		}
		assert.Equal(t, snapshot.RenewAt, wantRenewAt, step.name)
	}
}
