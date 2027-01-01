package rowgroups

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/fingon/overturetunkki/internal/catalog"
	"github.com/fingon/overturetunkki/internal/tilequery"
	"gotest.tools/v3/assert"
)

const (
	testVersion = "version-a"
	testSource  = "https://example.com/part.parquet"
)

func TestEstimate(t *testing.T) {
	// The square covers longitudes 0..90 and latitudes 0..66.5.
	east := tilequery.Square{Z: 2, X: 2, Y: 1}
	first := tilequery.Square{Z: 2, X: 0, Y: 1}
	bounds := east.Bounds()
	for _, test := range []struct {
		name   string
		square tilequery.Square
		group  Group
		want   Estimate
	}{
		{name: "inside", square: east, group: Group{Bounded: true, WestDeg: 1, EastDeg: 2, SouthDeg: 1, NorthDeg: 2}, want: Estimate{MinRows: 10, MaxRows: 10}},
		{name: "straddling", square: east, group: Group{Bounded: true, WestDeg: -1, EastDeg: 2, SouthDeg: 1, NorthDeg: 2}, want: Estimate{MaxRows: 10}},
		{name: "touching west edge", square: east, group: Group{Bounded: true, WestDeg: bounds.WestDeg, EastDeg: 2, SouthDeg: 1, NorthDeg: 2}, want: Estimate{MaxRows: 10}},
		{name: "touching north edge", square: east, group: Group{Bounded: true, WestDeg: 1, EastDeg: 2, SouthDeg: 1, NorthDeg: bounds.NorthDeg}, want: Estimate{MaxRows: 10}},
		{name: "outside longitude", square: east, group: Group{Bounded: true, WestDeg: 91, EastDeg: 92, SouthDeg: 1, NorthDeg: 2}},
		{name: "outside latitude", square: east, group: Group{Bounded: true, WestDeg: 1, EastDeg: 2, SouthDeg: -2, NorthDeg: -1}},
		{name: "unbounded", square: east, want: Estimate{MaxRows: 10}},
		{name: "wrapped boxes widen", square: east, group: Group{Bounded: true, WestDeg: -179, EastDeg: 179, SouthDeg: 1, NorthDeg: 2}, want: Estimate{MaxRows: 10}},
		{name: "antimeridian in first column", square: first, group: Group{Bounded: true, WestDeg: 179, EastDeg: 180, SouthDeg: 1, NorthDeg: 2}, want: Estimate{MaxRows: 10}},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.group.Rows = 10
			var estimate Estimate
			estimate.Add(test.square, []Group{test.group})
			assert.Equal(t, estimate, test.want)
		})
	}
}

func testAsset() catalog.Asset {
	return catalog.Asset{Href: testSource, RowCount: 3, RowGroupCount: 2}
}

func testGroups() []Group {
	return []Group{{Rows: 1, Bounded: true, EastDeg: 0.1}, {Rows: 2}}
}

func TestIndexFetchesOnceAndSurvivesRestart(t *testing.T) {
	root := t.TempDir()
	var fetches atomic.Int32
	fetch := func(context.Context, string) ([]Group, error) {
		fetches.Add(1)
		return testGroups(), nil
	}
	index, err := NewIndex(root)
	assert.NilError(t, err)
	var wait sync.WaitGroup
	for range 8 {
		wait.Go(func() {
			groups, err := index.Groups(t.Context(), testVersion, testAsset(), fetch)
			assert.Check(t, err)
			assert.Check(t, len(groups) == 2)
		})
	}
	wait.Wait()
	assert.Equal(t, fetches.Load(), int32(1))

	reopened, err := NewIndex(root)
	assert.NilError(t, err)
	assert.NilError(t, reopened.RetainCatalogVersion(testVersion))
	groups, err := reopened.Groups(t.Context(), testVersion, testAsset(), fetch)
	assert.NilError(t, err)
	assert.DeepEqual(t, groups, testGroups())
	assert.Equal(t, fetches.Load(), int32(1))

	// Corrupt records are refetched.
	path := reopened.recordPath(assetKey{catalogVersion: testVersion, source: testSource})
	assert.NilError(t, os.WriteFile(path, []byte("{"), 0o600))
	corrupted, err := NewIndex(root)
	assert.NilError(t, err)
	_, err = corrupted.Groups(t.Context(), testVersion, testAsset(), fetch)
	assert.NilError(t, err)
	assert.Equal(t, fetches.Load(), int32(2))

	assert.NilError(t, corrupted.RetainCatalogVersion("version-b"))
	directories, err := os.ReadDir(filepath.Join(root, indexDirectory))
	assert.NilError(t, err)
	assert.Equal(t, len(directories), 0)
	_, err = corrupted.Groups(t.Context(), testVersion, testAsset(), fetch)
	assert.NilError(t, err)
	assert.Equal(t, fetches.Load(), int32(3))
}

func TestIndexDoesNotTrustContradictoryStatistics(t *testing.T) {
	for name, asset := range map[string]catalog.Asset{
		"rows":   {Href: testSource, RowCount: 4, RowGroupCount: 2},
		"groups": {Href: testSource, RowCount: 3, RowGroupCount: 3},
	} {
		t.Run(name, func(t *testing.T) {
			index, err := NewIndex(t.TempDir())
			assert.NilError(t, err)
			groups, err := index.Groups(t.Context(), testVersion, asset, func(context.Context, string) ([]Group, error) { return testGroups(), nil })
			assert.NilError(t, err)
			assert.DeepEqual(t, groups, []Group{{Rows: asset.RowCount}})
		})
	}
}

func TestIndexRetriesFailedFetchAndHonorsCancellation(t *testing.T) {
	index, err := NewIndex(t.TempDir())
	assert.NilError(t, err)
	failure := errors.New("upstream failure")
	_, err = index.Groups(t.Context(), testVersion, testAsset(), func(context.Context, string) ([]Group, error) { return nil, failure })
	assert.Assert(t, errors.Is(err, failure))
	_, err = index.Groups(t.Context(), testVersion, testAsset(), func(context.Context, string) ([]Group, error) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, waitErr := index.Groups(ctx, testVersion, testAsset(), nil)
		assert.Assert(t, errors.Is(waitErr, context.Canceled))
		return testGroups(), nil
	})
	assert.NilError(t, err)
}
