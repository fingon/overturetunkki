//nolint:tagliatelle // Persisted negative records use the documented snake_case schema.
package cache

import (
	"cmp"
	"container/list"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type RejectionLimit string

const (
	RejectionLimitRows  RejectionLimit = "rows"
	RejectionLimitBytes RejectionLimit = "compressed_bytes"

	negativeDirectory = "negative"
)

var ErrNegativeCacheClosed = errors.New("negative cache is closed")

type SizeRejection struct {
	key       Key
	limit     RejectionLimit
	actual    int64
	threshold int64
	proof     *struct{}
}

type NegativeOptions struct {
	Root       string
	MaxEntries int
}

// NegativeCache persists proven size rejections under the cache root. The
// root must be owned by an open Cache, whose lock guards exclusive access.
// Entries do not expire; they are scoped by catalog version in their key.
type NegativeCache struct {
	directory  string
	maxEntries int

	mu      sync.Mutex
	closed  bool
	entries map[string]*negativeEntry
	lru     *list.List
}

type negativeEntry struct {
	digest    string
	rejection SizeRejection
	element   *list.Element
}

type negativeRecord struct {
	Key           Key            `json:"key"`
	Limit         RejectionLimit `json:"limit"`
	Actual        int64          `json:"actual"`
	Threshold     int64          `json:"threshold"`
	CreatedUnixNS int64          `json:"created_unix_ns"`
}

func NewSizeRejection(key Key, limit RejectionLimit, actual, threshold int64) (SizeRejection, error) {
	if _, err := key.digest(); err != nil {
		return SizeRejection{}, fmt.Errorf("create size rejection: %w", err)
	}
	if limit != RejectionLimitRows && limit != RejectionLimitBytes {
		return SizeRejection{}, fmt.Errorf("create size rejection: limit %q is unsupported", limit)
	}
	if actual <= 0 || threshold < 0 || actual <= threshold {
		return SizeRejection{}, fmt.Errorf("create size rejection: actual %d must exceed nonnegative threshold %d", actual, threshold)
	}
	return SizeRejection{key: key, limit: limit, actual: actual, threshold: threshold, proof: &struct{}{}}, nil
}

func (rejection SizeRejection) Key() Key {
	return rejection.key
}

func (rejection SizeRejection) Limit() RejectionLimit {
	return rejection.limit
}

func (rejection SizeRejection) Actual() int64 {
	return rejection.actual
}

func (rejection SizeRejection) Threshold() int64 {
	return rejection.threshold
}

func NewNegativeCache(options NegativeOptions) (*NegativeCache, error) {
	if options.MaxEntries <= 0 {
		return nil, fmt.Errorf("negative cache max entries must be positive, got %d", options.MaxEntries)
	}
	if options.Root == "" || !filepath.IsAbs(options.Root) {
		return nil, fmt.Errorf("negative cache root must be absolute, got %q", options.Root)
	}
	cache := &NegativeCache{
		directory:  filepath.Join(options.Root, negativeDirectory),
		maxEntries: options.MaxEntries,
		entries:    make(map[string]*negativeEntry),
		lru:        list.New(),
	}
	if err := os.MkdirAll(cache.directory, 0o750); err != nil {
		return nil, fmt.Errorf("create negative cache directory: %w", err)
	}
	if err := cache.load(); err != nil {
		return nil, fmt.Errorf("load negative cache: %w", err)
	}
	return cache, nil
}

func (cache *NegativeCache) load() error {
	var records []negativeRecord
	err := filepath.WalkDir(cache.directory, func(path string, directory os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return fmt.Errorf("walk negative cache %q: %w", path, walkErr)
		}
		if directory.IsDir() {
			return nil
		}
		record, err := readNegativeRecord(path)
		if err != nil {
			if removeErr := removeCachePath(path); removeErr != nil {
				return fmt.Errorf("remove invalid negative record %q: %w; cause: %w", path, removeErr, err)
			}
			slog.Warn("removed invalid negative cache record", "path", path, "error", err)
			return nil
		}
		records = append(records, record)
		return nil
	})
	if err != nil {
		return err
	}
	slices.SortFunc(records, func(left, right negativeRecord) int {
		return cmp.Compare(left.CreatedUnixNS, right.CreatedUnixNS)
	})
	for _, record := range records {
		rejection, err := NewSizeRejection(record.Key, record.Limit, record.Actual, record.Threshold)
		if err != nil {
			return fmt.Errorf("rebuild validated negative record: %w", err)
		}
		digest, err := record.Key.digest()
		if err != nil {
			return fmt.Errorf("digest validated negative record: %w", err)
		}
		cache.insertLocked(digest, rejection)
	}
	if err := cache.evictLocked(); err != nil {
		return err
	}
	slog.Debug("negative cache loaded", "directory", cache.directory, "entries", len(cache.entries))
	return nil
}

func readNegativeRecord(path string) (negativeRecord, error) {
	baseName := filepath.Base(path)
	if !strings.HasSuffix(baseName, sidecarSuffix) || strings.HasPrefix(baseName, temporaryPrefix) {
		return negativeRecord{}, errors.New("unexpected negative cache file")
	}
	var record negativeRecord
	if err := ReadJSONBounded(path, &record); err != nil {
		return negativeRecord{}, err
	}
	digest, err := record.Key.digest()
	if err != nil {
		return negativeRecord{}, err
	}
	if digest+sidecarSuffix != baseName || filepath.Base(filepath.Dir(path)) != digest[:2] {
		return negativeRecord{}, fmt.Errorf("negative record key digest %q does not match path", digest)
	}
	if _, err := NewSizeRejection(record.Key, record.Limit, record.Actual, record.Threshold); err != nil {
		return negativeRecord{}, err
	}
	return record, nil
}

func (cache *NegativeCache) recordPath(digest string) string {
	return filepath.Join(cache.directory, digest[:2], digest+sidecarSuffix)
}

func (cache *NegativeCache) Put(rejection SizeRejection) error {
	if cache == nil {
		return errors.New("put negative cache entry: cache is nil")
	}
	if rejection.proof == nil {
		return errors.New("put negative cache entry: rejection is not proven")
	}
	digest, err := rejection.key.digest()
	if err != nil {
		return fmt.Errorf("put negative cache entry: %w", err)
	}
	record := negativeRecord{
		Key:           rejection.key,
		Limit:         rejection.limit,
		Actual:        rejection.actual,
		Threshold:     rejection.threshold,
		CreatedUnixNS: time.Now().UnixNano(),
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return ErrNegativeCacheClosed
	}
	path := cache.recordPath(digest)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("put negative cache entry: create directory: %w", err)
	}
	if err := WriteJSONAtomic(path, record); err != nil {
		return fmt.Errorf("put negative cache entry: %w", err)
	}
	if existing := cache.entries[digest]; existing != nil {
		existing.rejection = rejection
		cache.lru.MoveToFront(existing.element)
		return nil
	}
	cache.insertLocked(digest, rejection)
	return cache.evictLocked()
}

func (cache *NegativeCache) insertLocked(digest string, rejection SizeRejection) {
	entry := &negativeEntry{digest: digest, rejection: rejection}
	entry.element = cache.lru.PushFront(entry)
	cache.entries[digest] = entry
}

func (cache *NegativeCache) evictLocked() error {
	for len(cache.entries) > cache.maxEntries {
		oldest := cache.lru.Back()
		if oldest == nil {
			return errors.New("negative cache LRU is empty")
		}
		entry, ok := oldest.Value.(*negativeEntry)
		if !ok {
			return fmt.Errorf("negative cache LRU contains %T, want *negativeEntry", oldest.Value)
		}
		if err := cache.removeEntryLocked(entry); err != nil {
			return fmt.Errorf("evict negative cache entry: %w", err)
		}
	}
	return nil
}

func (cache *NegativeCache) Get(key Key) (SizeRejection, bool, error) {
	if cache == nil {
		return SizeRejection{}, false, errors.New("get negative cache entry: cache is nil")
	}
	digest, err := key.digest()
	if err != nil {
		return SizeRejection{}, false, err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return SizeRejection{}, false, ErrNegativeCacheClosed
	}
	entry := cache.entries[digest]
	if entry == nil {
		return SizeRejection{}, false, nil
	}
	cache.lru.MoveToFront(entry.element)
	return entry.rejection, true, nil
}

func (cache *NegativeCache) Delete(key Key) error {
	if cache == nil {
		return errors.New("delete negative cache entry: cache is nil")
	}
	digest, err := key.digest()
	if err != nil {
		return err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return ErrNegativeCacheClosed
	}
	if entry := cache.entries[digest]; entry != nil {
		return cache.removeEntryLocked(entry)
	}
	return nil
}

// RetainCatalogVersion removes every entry recorded for another catalog version.
func (cache *NegativeCache) RetainCatalogVersion(catalogVersion string) error {
	if cache == nil {
		return errors.New("retain negative catalog entries: cache is nil")
	}
	if catalogVersion == "" {
		return errors.New("retain negative catalog entries: catalog version is empty")
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return ErrNegativeCacheClosed
	}
	var errs []error
	removed := 0
	for _, entry := range cache.entries {
		if entry.rejection.key.CatalogVersion == catalogVersion {
			continue
		}
		if err := cache.removeEntryLocked(entry); err != nil {
			errs = append(errs, err)
			continue
		}
		removed++
	}
	if removed > 0 {
		slog.Debug("negative cache entries invalidated", "catalog_version", catalogVersion, "removed", removed)
	}
	return errors.Join(errs...)
}

func (cache *NegativeCache) Close() error {
	if cache == nil {
		return errors.New("close negative cache: cache is nil")
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return nil
	}
	cache.closed = true
	cache.entries = make(map[string]*negativeEntry)
	cache.lru.Init()
	return nil
}

func (cache *NegativeCache) removeEntryLocked(entry *negativeEntry) error {
	cache.lru.Remove(entry.element)
	delete(cache.entries, entry.digest)
	path := cache.recordPath(entry.digest)
	if err := removeCachePath(path); err != nil {
		return fmt.Errorf("remove negative record %q: %w", path, err)
	}
	return nil
}
