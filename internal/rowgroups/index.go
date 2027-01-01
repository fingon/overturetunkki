//nolint:tagliatelle // Persisted records use the documented snake_case schema.
package rowgroups

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"github.com/fingon/overturetunkki/internal/cache"
	"github.com/fingon/overturetunkki/internal/catalog"
)

const (
	indexDirectory = "rowgroups"
	recordSuffix   = ".json"
)

type FetchFunc func(ctx context.Context, source string) ([]Group, error)

// Index persists row-group statistics under the cache root. The root must be
// owned by an open cache, whose lock guards exclusive access.
type Index struct {
	directory string

	mu     sync.Mutex
	assets map[assetKey]*assetEntry
}

type assetKey struct {
	catalogVersion string
	source         string
}

type assetEntry struct {
	// lock holds one token, so waiting for another caller's fetch is cancelable.
	lock   chan struct{}
	loaded bool
	groups []Group
}

type record struct {
	CatalogVersion string  `json:"catalog_version"`
	Source         string  `json:"source"`
	Groups         []Group `json:"groups"`
}

func NewIndex(root string) (*Index, error) {
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("row group index root must be absolute, got %q", root)
	}
	return &Index{directory: filepath.Join(root, indexDirectory), assets: make(map[assetKey]*assetEntry)}, nil
}

// Groups returns the statistics of one asset, fetching them at most once per
// catalog version. Statistics contradicting the manifest are reported as one
// unbounded group, which can neither prove nor exclude a rejection.
func (index *Index) Groups(ctx context.Context, catalogVersion string, asset catalog.Asset, fetch FetchFunc) ([]Group, error) {
	key := assetKey{catalogVersion: catalogVersion, source: asset.Href}
	index.mu.Lock()
	entry := index.assets[key]
	if entry == nil {
		entry = &assetEntry{lock: make(chan struct{}, 1)}
		index.assets[key] = entry
	}
	index.mu.Unlock()

	select {
	case entry.lock <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for row groups: %w", ctx.Err())
	}
	defer func() { <-entry.lock }()
	if entry.loaded {
		return entry.groups, nil
	}
	groups, found, err := index.read(key)
	if err != nil {
		return nil, err
	}
	if !found {
		if groups, err = fetch(ctx, asset.Href); err != nil {
			return nil, err
		}
		if err := index.write(key, groups); err != nil {
			return nil, err
		}
		slog.Debug("row groups fetched", "source", asset.Href, "catalog_version", catalogVersion, "groups", len(groups))
	}
	entry.groups = verified(asset, groups)
	entry.loaded = true
	return entry.groups, nil
}

func verified(asset catalog.Asset, groups []Group) []Group {
	var rowCount int64
	for _, group := range groups {
		rowCount += group.Rows
	}
	if rowCount == asset.RowCount && int64(len(groups)) == asset.RowGroupCount {
		return groups
	}
	slog.Warn("row group statistics contradict the catalog manifest", "source", asset.Href,
		"rows", rowCount, "manifest_rows", asset.RowCount, "groups", len(groups), "manifest_groups", asset.RowGroupCount)
	return []Group{{Rows: asset.RowCount}}
}

func (index *Index) read(key assetKey) ([]Group, bool, error) {
	path := index.recordPath(key)
	var stored record
	err := cache.ReadJSONBounded(path, &stored)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err == nil && (stored.CatalogVersion != key.catalogVersion || stored.Source != key.source) {
		err = errors.New("row group record does not match its path")
	}
	if err == nil {
		return stored.Groups, true, nil
	}
	if removeErr := os.Remove(path); removeErr != nil {
		return nil, false, fmt.Errorf("remove invalid row group record %q: %w; cause: %w", path, removeErr, err)
	}
	slog.Warn("removed invalid row group record", "path", path, "error", err)
	return nil, false, nil
}

func (index *Index) write(key assetKey, groups []Group) error {
	path := index.recordPath(key)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("create row group directory: %w", err)
	}
	if err := cache.WriteJSONAtomic(path, record{CatalogVersion: key.catalogVersion, Source: key.source, Groups: groups}); err != nil {
		return fmt.Errorf("store row groups: %w", err)
	}
	return nil
}

func (index *Index) recordPath(key assetKey) string {
	return filepath.Join(index.directory, digest(key.catalogVersion), digest(key.source)+recordSuffix)
}

func digest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// RetainCatalogVersion removes statistics recorded for other catalog versions.
func (index *Index) RetainCatalogVersion(catalogVersion string) error {
	index.mu.Lock()
	defer index.mu.Unlock()
	for key := range index.assets {
		if key.catalogVersion != catalogVersion {
			delete(index.assets, key)
		}
	}
	directories, err := os.ReadDir(index.directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("list row group versions: %w", err)
	}
	retained := digest(catalogVersion)
	var removeErrors []error
	for _, directory := range directories {
		if directory.Name() != retained {
			removeErrors = append(removeErrors, os.RemoveAll(filepath.Join(index.directory, directory.Name())))
		}
	}
	return errors.Join(removeErrors...)
}
