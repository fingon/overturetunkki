package cache

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"gotest.tools/v3/assert"
)

func newTestNegativeCache(t *testing.T, root string, maxEntries int) *NegativeCache {
	t.Helper()
	negative, err := NewNegativeCache(NegativeOptions{Root: root, MaxEntries: maxEntries})
	assert.NilError(t, err)
	t.Cleanup(func() { assert.NilError(t, negative.Close()) })
	return negative
}

func negativeTestKey(tile string) Key {
	key := testKey()
	key.Tile = tile
	return key
}

func putTestRejection(t *testing.T, negative *NegativeCache, key Key, limit RejectionLimit) {
	t.Helper()
	rejection, err := NewSizeRejection(key, limit, 11, 10)
	assert.NilError(t, err)
	assert.NilError(t, negative.Put(rejection))
}

func negativeRecordExists(t *testing.T, root string, key Key) bool {
	t.Helper()
	digest, err := key.digest()
	assert.NilError(t, err)
	_, err = os.Stat(filepath.Join(root, negativeDirectory, digest[:2], digest+sidecarSuffix))
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	assert.NilError(t, err)
	return true
}

func TestNegativeCacheStoresOnlyProvenRejectionsAndEvictsLRU(t *testing.T) {
	root := t.TempDir()
	negative := newTestNegativeCache(t, root, 2)
	firstKey := negativeTestKey("8928308280fffff")
	secondKey := negativeTestKey("8928308280ffffe")
	thirdKey := negativeTestKey("8928308280ffffd")
	putTestRejection(t, negative, firstKey, RejectionLimitRows)
	putTestRejection(t, negative, secondKey, RejectionLimitBytes)
	_, ok, err := negative.Get(firstKey)
	assert.NilError(t, err)
	assert.Assert(t, ok)
	putTestRejection(t, negative, thirdKey, RejectionLimitRows)
	_, ok, err = negative.Get(secondKey)
	assert.NilError(t, err)
	assert.Assert(t, !ok)
	assert.Assert(t, !negativeRecordExists(t, root, secondKey))
	got, ok, err := negative.Get(firstKey)
	assert.NilError(t, err)
	assert.Assert(t, ok)
	assert.Equal(t, got.Limit(), RejectionLimitRows)
	assert.Equal(t, got.Actual(), int64(11))
	assert.Equal(t, got.Threshold(), int64(10))

	unproven := SizeRejection{key: thirdKey, limit: RejectionLimitRows, actual: 2, threshold: 1}
	assert.Assert(t, negative.Put(unproven) != nil)
	assert.NilError(t, negative.Delete(thirdKey))
	_, ok, err = negative.Get(thirdKey)
	assert.NilError(t, err)
	assert.Assert(t, !ok)
	assert.Assert(t, !negativeRecordExists(t, root, thirdKey))
	assert.NilError(t, negative.Close())
	_, _, err = negative.Get(firstKey)
	assert.Assert(t, errors.Is(err, ErrNegativeCacheClosed))
}

func TestSizeRejectionValidation(t *testing.T) {
	key := testKey()
	cases := []struct {
		name      string
		limit     RejectionLimit
		actual    int64
		threshold int64
		valid     bool
	}{
		{name: "unknown limit", limit: "other", actual: 2, threshold: 1},
		{name: "zero actual", limit: RejectionLimitRows, actual: 0, threshold: 1},
		{name: "negative threshold", limit: RejectionLimitRows, actual: 1, threshold: -1},
		{name: "not over threshold", limit: RejectionLimitRows, actual: 1, threshold: 1},
		{name: "bytes", limit: RejectionLimitBytes, actual: 2, threshold: 1, valid: true},
		{name: "rows zero threshold", limit: RejectionLimitRows, actual: 1, threshold: 0, valid: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewSizeRejection(key, test.limit, test.actual, test.threshold)
			assert.Equal(t, err == nil, test.valid)
		})
	}
}

func TestNegativeCachePersistsAcrossReopen(t *testing.T) {
	root := t.TempDir()
	keys := []Key{negativeTestKey("a"), negativeTestKey("b"), negativeTestKey("c")}
	first, err := NewNegativeCache(NegativeOptions{Root: root, MaxEntries: len(keys)})
	assert.NilError(t, err)
	for _, key := range keys {
		putTestRejection(t, first, key, RejectionLimitBytes)
	}
	assert.NilError(t, first.Close())

	reopened := newTestNegativeCache(t, root, len(keys)-1)
	_, ok, err := reopened.Get(keys[0])
	assert.NilError(t, err)
	assert.Assert(t, !ok, "oldest record must be evicted when reopening with a smaller bound")
	assert.Assert(t, !negativeRecordExists(t, root, keys[0]))
	for _, key := range keys[1:] {
		got, ok, err := reopened.Get(key)
		assert.NilError(t, err)
		assert.Assert(t, ok)
		assert.Equal(t, got.Key(), key)
		assert.Equal(t, got.Limit(), RejectionLimitBytes)
		assert.Equal(t, got.Actual(), int64(11))
		assert.Equal(t, got.Threshold(), int64(10))
	}
}

func TestNegativeCacheRemovesInvalidRecordsAtLoad(t *testing.T) {
	root := t.TempDir()
	valid := negativeTestKey("valid")
	first, err := NewNegativeCache(NegativeOptions{Root: root, MaxEntries: 4})
	assert.NilError(t, err)
	putTestRejection(t, first, valid, RejectionLimitRows)
	assert.NilError(t, first.Close())

	misplaced := negativeTestKey("misplaced")
	misplacedDigest, err := misplaced.digest()
	assert.NilError(t, err)
	validDigest, err := valid.digest()
	assert.NilError(t, err)
	validBody, err := os.ReadFile(filepath.Join(root, negativeDirectory, validDigest[:2], validDigest+sidecarSuffix))
	assert.NilError(t, err)
	directory := filepath.Join(root, negativeDirectory, "zz")
	assert.NilError(t, os.MkdirAll(directory, 0o750))
	invalid := map[string][]byte{
		"corrupt" + sidecarSuffix:           []byte("{"),
		misplacedDigest + sidecarSuffix:     validBody,
		temporaryPrefix + "leftover":        []byte("{}"),
		"unexpected.parquet":                []byte("data"),
		"unsupported-limit" + sidecarSuffix: []byte(`{"key":{"catalog_version":"v","projection_id":"p","tile":"t","size_policy_id":"s"},"limit":"other","actual":2,"threshold":1}`),
	}
	for name, body := range invalid {
		assert.NilError(t, os.WriteFile(filepath.Join(directory, name), body, 0o600))
	}

	reopened := newTestNegativeCache(t, root, 4)
	_, ok, err := reopened.Get(valid)
	assert.NilError(t, err)
	assert.Assert(t, ok)
	for name := range invalid {
		_, err := os.Stat(filepath.Join(directory, name))
		assert.Assert(t, errors.Is(err, os.ErrNotExist), "file %s must be removed", name)
	}
}

func TestNegativeCacheRetainsOnlyCatalogVersion(t *testing.T) {
	root := t.TempDir()
	negative := newTestNegativeCache(t, root, 4)
	current := negativeTestKey("current")
	stale := negativeTestKey("stale")
	stale.CatalogVersion = "release+sha256:old"
	putTestRejection(t, negative, current, RejectionLimitRows)
	putTestRejection(t, negative, stale, RejectionLimitRows)

	assert.NilError(t, negative.RetainCatalogVersion(current.CatalogVersion))
	_, ok, err := negative.Get(current)
	assert.NilError(t, err)
	assert.Assert(t, ok)
	_, ok, err = negative.Get(stale)
	assert.NilError(t, err)
	assert.Assert(t, !ok)
	assert.Assert(t, negativeRecordExists(t, root, current))
	assert.Assert(t, !negativeRecordExists(t, root, stale))
	assert.Assert(t, negative.RetainCatalogVersion("") != nil)
}

func TestNewNegativeCacheValidatesOptions(t *testing.T) {
	cases := []struct {
		name    string
		options NegativeOptions
	}{
		{name: "relative root", options: NegativeOptions{Root: "relative", MaxEntries: 1}},
		{name: "empty root", options: NegativeOptions{MaxEntries: 1}},
		{name: "zero entries", options: NegativeOptions{Root: t.TempDir()}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewNegativeCache(test.options)
			assert.Assert(t, err != nil)
		})
	}
}
