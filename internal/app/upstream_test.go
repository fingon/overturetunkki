//nolint:goconst // Independent scenarios keep fixture identities readable.
package app

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/fingon/overturetunkki/internal/cache"
	"github.com/fingon/overturetunkki/internal/catalog"
	"github.com/fingon/overturetunkki/internal/config"
	"github.com/fingon/overturetunkki/internal/tilequery"
	"github.com/fingon/overturetunkki/internal/worker"
	"github.com/uber/h3-go/v4"
	"gotest.tools/v3/assert"
)

const (
	upstreamRows      = 40960
	upstreamRowGroups = 20
	upstreamRelease   = "2026-01-01.0"
)

// upstream serves one Parquet partition over TLS and records transfers.
type upstream struct {
	generation  catalog.Generation
	caFile      string
	footerStart int64

	mu          sync.Mutex
	requests    int
	footerReads int
	sentBytes   int64
	block       chan struct{}
	blocked     chan struct{}
}

type countingWriter struct {
	http.ResponseWriter
	sentBytes int64
}

func (writer *countingWriter) Write(body []byte) (int, error) {
	count, err := writer.ResponseWriter.Write(body)
	writer.sentBytes += int64(count)
	return count, err
}

func (source *upstream) take() (requests, footerReads int, sentBytes int64) {
	source.mu.Lock()
	defer source.mu.Unlock()
	requests, footerReads, sentBytes = source.requests, source.footerReads, source.sentBytes
	source.requests, source.footerReads, source.sentBytes = 0, 0, 0
	return requests, footerReads, sentBytes
}

func newUpstream(t *testing.T) *upstream {
	t.Helper()
	if os.Getenv(duckdbExtensionDirectoryEnv) == "" {
		t.Skip("make test supplies pinned extensions")
	}
	path := filepath.Join(t.TempDir(), "source.parquet")
	statement, err := os.ReadFile(filepath.Join("testdata", "clustered-points.sql"))
	assert.NilError(t, err)
	generator := newTestTileProvider(t)
	generator.databases.extensionDirectory = os.Getenv(duckdbExtensionDirectoryEnv)
	lease, err := generator.databases.acquire(t.Context())
	assert.NilError(t, err)
	_, err = lease.connection.ExecContext(t.Context(), strings.ReplaceAll(string(statement), "{{path}}", path))
	assert.NilError(t, err)
	assert.NilError(t, lease.finish(nil))
	data, err := os.ReadFile(path)
	assert.NilError(t, err)

	source := &upstream{footerStart: int64(len(data)) - 8 - int64(binary.LittleEndian.Uint32(data[len(data)-8:]))}
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		source.mu.Lock()
		block, blocked := source.block, source.blocked
		source.mu.Unlock()
		if block != nil {
			select {
			case blocked <- struct{}{}:
			default:
			}
			select {
			case <-block:
			case <-request.Context().Done():
				return
			}
		}
		writer.Header().Set("ETag", `"source"`)
		counter := &countingWriter{ResponseWriter: writer}
		http.ServeContent(counter, request, "source.parquet", time.Unix(0, 0), bytes.NewReader(data))
		var start, end int64
		_, scanErr := fmt.Sscanf(request.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		source.mu.Lock()
		defer source.mu.Unlock()
		source.requests++
		source.sentBytes += counter.sentBytes
		if request.Method == http.MethodGet && (scanErr != nil || end >= source.footerStart) {
			source.footerReads++
		}
	}))
	t.Cleanup(server.Close)
	source.caFile = filepath.Join(t.TempDir(), "ca.pem")
	assert.NilError(t, os.WriteFile(source.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	generation, _ := testH3Generation(t)
	snapshot := &generation.Snapshot
	snapshot.Release = upstreamRelease
	snapshot.CollectionID = catalog.DefaultCollectionID
	snapshot.AssetHost = strings.TrimPrefix(server.URL, "https://")
	snapshot.Manifest = []catalog.Asset{{
		PartitionID: "00000", Href: server.URL + "/release/" + upstreamRelease + "/theme=places/type=place/part-00000-x.zstd.parquet",
		BBox: [4]float64{10, 50, 11, 50.5}, RowCount: upstreamRows, RowGroupCount: upstreamRowGroups, SizeBytes: int64(len(data)),
	}}
	source.generation = generation
	return source
}

// provider opens a service at root; closing it allows reopening the same root.
func (source *upstream) provider(t *testing.T, root string, maxRows int64) *tileProvider {
	t.Helper()
	cfg, err := config.Parse([]string{
		"--cache-dir=" + root, "--worker-count=2", "--fields=id,geometry,names", "--tile-timeout=20s", "--min-tile-resolution=0",
		fmt.Sprintf("--max-tile-rows=%d", maxRows), "--asset-ca-file=" + source.caFile, "--extension-directory=" + os.Getenv(duckdbExtensionDirectoryEnv),
	})
	assert.NilError(t, err)
	tileCache, err := cache.New(cache.Options{Root: root, MaxBytes: cfg.CacheMaxBytes, MaxEntries: cfg.CacheMaxEntries})
	assert.NilError(t, err)
	negative, err := cache.NewNegativeCache(cache.NegativeOptions{Root: root, MaxEntries: int(cfg.NegativeCacheEntries)})
	assert.NilError(t, err)
	scratch, err := cache.NewScratchPool(cfg.ScratchMaxBytes)
	assert.NilError(t, err)
	provider, err := newTileProvider(cfg, tileCache, negative, scratch)
	assert.NilError(t, err)
	t.Cleanup(func() { assert.NilError(t, provider.Close()) })
	return provider
}

func (source *upstream) fetch(ctx context.Context, provider *tileProvider, query tilequery.Query) error {
	tile, err := provider.Get(ctx, source.generation, query)
	if err != nil {
		return err
	}
	return tile.Reader.Close()
}

func squareAt(t *testing.T, zoom int, longitudeDeg, latitudeDeg float64) tilequery.Query {
	t.Helper()
	for x := range 1 << zoom {
		for y := range 1 << zoom {
			square := tilequery.Square{Z: zoom, X: x, Y: y}
			if square.Contains(latitudeDeg, longitudeDeg) {
				return tilequery.Query{Square: &square}
			}
		}
	}
	t.Fatal("no square contains the point")
	return tilequery.Query{}
}

func TestProvenRejectionReadsOnlyFooterOnce(t *testing.T) {
	source := newUpstream(t)
	root := t.TempDir()
	provider := source.provider(t, root, 5000)
	assert.Assert(t, errors.Is(source.fetch(t.Context(), provider, squareAt(t, 5, 10.5, 50.1)), worker.ErrTooManyRows))
	requests, footerReads, sentBytes := source.take()
	assert.Assert(t, footerReads > 0)
	footerBytes := source.generation.Snapshot.Manifest[0].SizeBytes - source.footerStart
	assert.Assert(t, sentBytes <= footerBytes+64<<10, "requests=%d sent=%d footer=%d", requests, sentBytes, footerBytes)

	assert.Assert(t, errors.Is(source.fetch(t.Context(), provider, squareAt(t, 4, 10.5, 50.1)), worker.ErrTooManyRows))
	requests, _, _ = source.take()
	assert.Equal(t, requests, 0)

	assert.NilError(t, provider.Close())
	restarted := source.provider(t, root, 5000)
	assert.Assert(t, errors.Is(source.fetch(t.Context(), restarted, squareAt(t, 3, 10.5, 50.1)), worker.ErrTooManyRows))
	requests, _, _ = source.take()
	assert.Equal(t, requests, 0)
}

func TestColdBuildsShareFooterUntilCatalogChanges(t *testing.T) {
	source := newUpstream(t)
	provider := source.provider(t, t.TempDir(), upstreamRows)
	assert.NilError(t, source.fetch(t.Context(), provider, squareAt(t, 9, 10.1, 50.1)))
	_, footerReads, _ := source.take()
	assert.Assert(t, footerReads > 0)
	assert.NilError(t, source.fetch(t.Context(), provider, squareAt(t, 9, 10.9, 50.1)))
	requests, footerReads, _ := source.take()
	assert.Assert(t, requests > 0)
	assert.Equal(t, footerReads, 0)

	source.generation.Snapshot.CatalogVersion = "changed"
	assert.NilError(t, source.fetch(t.Context(), provider, squareAt(t, 9, 10.1, 50.1)))
	_, footerReads, _ = source.take()
	assert.Assert(t, footerReads > 0)
	entries, err := os.ReadDir(provider.settings.ScratchDirectory)
	assert.NilError(t, err)
	assert.Equal(t, len(entries), 1)
}

func TestClassificationMatchesExactCounts(t *testing.T) {
	source := newUpstream(t)
	provider := source.provider(t, t.TempDir(), upstreamRows)
	lease, err := provider.databases.acquire(t.Context())
	assert.NilError(t, err)
	defer func() { assert.NilError(t, lease.finish(nil)) }()
	for _, query := range []tilequery.Query{squareAt(t, 5, 10.5, 50.1), squareAt(t, 7, 10.1, 50.1), squareAt(t, 8, 10.5, 50.1), squareAt(t, 9, 10.9, 50.3), squareAt(t, 10, 10.3, 50.2)} {
		plan, err := worker.BuildQueryPlan(query, provider.fields, source.generation.Snapshot.Schema)
		assert.NilError(t, err)
		exact, err := worker.BuildCandidateQuery(plan, source.generation.Snapshot, upstreamRows)
		assert.NilError(t, err)
		var rowCount int64
		assert.NilError(t, lease.connection.QueryRowContext(t.Context(), "SELECT count(*) FROM ("+exact.SQL+")", exact.Args...).Scan(&rowCount))
		assert.Assert(t, rowCount > 1)
		for _, limit := range []int64{rowCount - 1, rowCount, rowCount + 1} {
			t.Run(fmt.Sprintf("%s limit %+d", query, limit-rowCount), func(t *testing.T) {
				limited := source.provider(t, t.TempDir(), limit)
				err := source.fetch(t.Context(), limited, query)
				if limit < rowCount {
					assert.Assert(t, errors.Is(err, worker.ErrTooManyRows), err)
				} else {
					assert.NilError(t, err)
				}
			})
		}
	}
}

func TestProbeBytesAreReusedByFittingBuild(t *testing.T) {
	source := newUpstream(t)
	query := squareAt(t, 8, 10.5, 50.1)
	transfer := func(probe bool) int64 {
		provider := source.provider(t, t.TempDir(), upstreamRows)
		plan, err := worker.BuildQueryPlan(query, provider.fields, source.generation.Snapshot.Schema)
		assert.NilError(t, err)
		lease, err := provider.databases.acquire(t.Context())
		assert.NilError(t, err)
		source.take()
		_, err = worker.BuildTileWithSettings(t.Context(), worker.RuntimeTileRequest{
			Conn: lease.connection, Plan: plan, Snapshot: source.generation.Snapshot, MaxRows: upstreamRows,
			OutputPath: filepath.Join(t.TempDir(), "tile.parquet"), Settings: provider.settings, ProbeRows: probe,
		})
		assert.NilError(t, err)
		assert.NilError(t, lease.finish(nil))
		_, _, sentBytes := source.take()
		return sentBytes
	}
	without, with := transfer(false), transfer(true)
	t.Logf("without probe %d bytes, with probe %d bytes", without, with)
	assert.Assert(t, with <= without+without/20, "without=%d with=%d", without, with)
}

func TestH3PrecheckRejectsBeforeDownloadingSiblings(t *testing.T) {
	source := newUpstream(t)
	provider := source.provider(t, t.TempDir(), 3000)
	for _, longitude := range []float64{10.2, 10.5, 10.8} {
		cell, err := h3.LatLngToCell(h3.LatLng{Lat: 50.2, Lng: longitude}, 4)
		assert.NilError(t, err)
		err = source.fetch(t.Context(), provider, tilequery.Query{Cell: cell.String()})
		sourceError, ok := errors.AsType[*worker.SourceSquareError](err)
		assert.Assert(t, ok, err)
		assert.Assert(t, errors.Is(sourceError, worker.ErrTooManyRows))
	}
	_, _, sentBytes := source.take()
	assert.Assert(t, sentBytes <= source.generation.Snapshot.Manifest[0].SizeBytes-source.footerStart+64<<10)
	assert.Equal(t, provider.cache.Stats().UsedEntries, int64(0))
}

func TestCanceledBuildLeavesSharedInstanceUsable(t *testing.T) {
	source := newUpstream(t)
	provider := source.provider(t, t.TempDir(), upstreamRows)
	source.mu.Lock()
	source.block, source.blocked = make(chan struct{}), make(chan struct{}, 1)
	blocked := source.blocked
	source.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	generation := source.generation
	generation.Context = ctx
	failed := make(chan error, 1)
	go func() {
		_, err := provider.Get(t.Context(), generation, squareAt(t, 9, 10.1, 50.1))
		failed <- err
	}()
	<-blocked
	cancel()
	source.mu.Lock()
	close(source.block)
	source.block = nil
	source.mu.Unlock()
	assert.Assert(t, <-failed != nil)
	results := make(chan error, 2)
	for _, longitude := range []float64{10.1, 10.9} {
		query := squareAt(t, 9, longitude, 50.1)
		go func() { results <- source.fetch(t.Context(), provider, query) }()
	}
	assert.NilError(t, <-results)
	assert.NilError(t, <-results)
}

func TestDatabaseRetirement(t *testing.T) {
	provider := newTestTileProvider(t)
	pool := &provider.databases
	pool.extensionDirectory = os.Getenv(duckdbExtensionDirectoryEnv)
	if pool.extensionDirectory == "" {
		t.Skip("make test supplies pinned extensions")
	}
	first, err := pool.acquire(t.Context())
	assert.NilError(t, err)
	assert.NilError(t, pool.rotate())
	second, err := pool.acquire(t.Context())
	assert.NilError(t, err)
	assert.Assert(t, first.instance != second.instance)
	_, err = first.connection.ExecContext(t.Context(), "SELECT 1")
	assert.NilError(t, err)
	assert.NilError(t, first.finish(nil))
	_, err = os.Stat(first.instance.scratchDirectory)
	assert.Assert(t, errors.Is(err, os.ErrNotExist))

	assert.NilError(t, second.finish(fmt.Errorf("build: %w", &duckdb.Error{Type: duckdb.ErrorTypeFatal})))
	third, err := pool.acquire(t.Context())
	assert.NilError(t, err)
	assert.Assert(t, second.instance != third.instance)
	assert.NilError(t, third.finish(errors.New("ordinary failure")))
	assert.Assert(t, pool.current == third.instance)
	assert.NilError(t, provider.Close())
	_, err = pool.acquire(t.Context())
	assert.ErrorContains(t, err, "closed")
}
