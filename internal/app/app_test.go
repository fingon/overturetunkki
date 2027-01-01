package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fingon/overturetunkki/internal/cache"
	"github.com/fingon/overturetunkki/internal/catalog"
	"github.com/fingon/overturetunkki/internal/config"
	"github.com/fingon/overturetunkki/internal/rowgroups"
	"github.com/fingon/overturetunkki/internal/tilequery"
	"github.com/fingon/overturetunkki/internal/worker"
	"github.com/uber/h3-go/v4"
	"gotest.tools/v3/assert"
)

func TestRunStopsOnCancellation(t *testing.T) {
	cfg, err := config.Parse(nil)
	assert.NilError(t, err)
	cfg.CacheDir = t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.NilError(t, Run(ctx, cfg))
}

func TestRunDeadlineIsReturned(t *testing.T) {
	cfg, err := config.Parse(nil)
	assert.NilError(t, err)
	if err != nil {
		return
	}
	cfg.CacheDir = t.TempDir()
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	assert.ErrorContains(t, Run(ctx, cfg), "deadline exceeded")
}

func TestTileProviderRemembersOutputSizeRejectionWithoutByteCounts(t *testing.T) {
	negative, err := cache.NewNegativeCache(cache.NegativeOptions{Root: t.TempDir(), MaxEntries: 3})
	assert.NilError(t, err)
	if err != nil {
		return
	}
	t.Cleanup(func() { assert.NilError(t, negative.Close()) })

	provider := &tileProvider{negative: negative, maxBytes: 100}
	cases := []struct {
		name string
		err  error
	}{
		{name: "complete typed error", err: &worker.OutputTooLargeError{ActualBytes: 101, LimitBytes: 100}},
		{name: "incomplete typed error", err: &worker.OutputTooLargeError{}},
		{name: "sentinel error", err: worker.ErrOutputTooLarge},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			key := cache.Key{
				CatalogVersion: "release",
				ProjectionID:   testSourceProjectionID,
				Tile:           test.name,
				SizePolicyID:   testSourcePolicyID,
			}
			assert.NilError(t, provider.rememberSizeRejection(key, test.err))
			rejection, ok, getErr := negative.Get(key)
			assert.NilError(t, getErr)
			assert.Assert(t, ok)
			if getErr == nil && ok {
				assert.Equal(t, rejection.Actual(), int64(101))
				assert.Equal(t, rejection.Threshold(), int64(100))
			}
		})
	}
}

func TestTileProviderReloadsRejectionsForObservedCatalogVersion(t *testing.T) {
	root := t.TempDir()
	current := cache.Key{CatalogVersion: "release-current", ProjectionID: testSourceProjectionID, Tile: "current", SizePolicyID: testSourcePolicyID}
	stale := current
	stale.CatalogVersion = "release-stale"
	stale.Tile = "stale"

	first, err := cache.NewNegativeCache(cache.NegativeOptions{Root: root, MaxEntries: 4})
	assert.NilError(t, err)
	writer := &tileProvider{negative: first, maxBytes: 100}
	for _, key := range []cache.Key{current, stale} {
		assert.NilError(t, writer.rememberSizeRejection(key, &worker.TooManyRowsError{ActualRows: 11, LimitRows: 10}))
	}
	assert.NilError(t, first.Close())

	reopened, err := cache.NewNegativeCache(cache.NegativeOptions{Root: root, MaxEntries: 4})
	assert.NilError(t, err)
	t.Cleanup(func() { assert.NilError(t, reopened.Close()) })
	rowGroups, err := rowgroups.NewIndex(root)
	assert.NilError(t, err)
	restarted := &tileProvider{negative: reopened, rowGroups: rowGroups, maxBytes: 100}
	assert.NilError(t, restarted.observeCatalogVersion(current.CatalogVersion))
	rejection, ok, err := reopened.Get(current)
	assert.NilError(t, err)
	assert.Assert(t, ok)
	assert.Assert(t, errors.Is(rejectionError(rejection), worker.ErrTooManyRows))
	_, ok, err = reopened.Get(stale)
	assert.NilError(t, err)
	assert.Assert(t, !ok)
}

func TestTileProviderRejectsCoarseTilesBeforeCache(t *testing.T) {
	provider := &tileProvider{minResolution: config.DefaultMinTileResolution}
	for resolution := range config.DefaultMinTileResolution {
		cell, err := h3.LatLngToCell(h3.LatLng{Lat: 60.17, Lng: 24.94}, resolution)
		assert.NilError(t, err)
		_, err = provider.Get(t.Context(), catalog.Generation{}, tilequery.Query{Cell: cell.String()})
		assert.Assert(t, errors.Is(err, worker.ErrResolutionTooCoarse))
		tooCoarse, ok := errors.AsType[*worker.ResolutionTooCoarseError](err)
		assert.Assert(t, ok)
		assert.Equal(t, tooCoarse.MinResolution, config.DefaultMinTileResolution)
	}
	cfg, err := config.Parse(nil)
	assert.NilError(t, err)
	original := sizePolicyID(cfg, 7)
	assert.Assert(t, sizePolicyID(cfg, 8) != original)
	cfg.MinTileResolution++
	assert.Assert(t, sizePolicyID(cfg, 7) != original)
}

func TestTileProviderRejectsCoarseXYZBeforeCache(t *testing.T) {
	provider := &tileProvider{minResolution: config.DefaultMinTileResolution}
	query := tilequery.Query{Square: &tilequery.Square{}}
	_, err := provider.Get(t.Context(), catalog.Generation{}, query)
	assert.Assert(t, errors.Is(err, worker.ErrZoomTooCoarse))
	tooCoarse, ok := errors.AsType[*worker.ZoomTooCoarseError](err)
	assert.Assert(t, ok)
	assert.Equal(t, tooCoarse.MinZoom, 7)
	_, err = provider.get(t.Context(), catalog.Generation{}, query, true)
	assert.Assert(t, !errors.Is(err, worker.ErrZoomTooCoarse))
	assert.ErrorContains(t, err, "catalog generation context is nil")
}
