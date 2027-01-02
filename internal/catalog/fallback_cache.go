//nolint:tagliatelle // The persisted fallback record uses the documented snake_case schema.
package catalog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fingon/overturetunkki/internal/cache"
)

const (
	// fallbackRenewAfter is the age after which a demanded check renews a
	// cached fallback validation from the asset host.
	fallbackRenewAfter = 24 * time.Hour
	// fallbackExpiry bounds how long a fallback validation is reused at all.
	fallbackExpiry = 36 * time.Hour
	// fallbackRenewRetry spaces renewal attempts after a failed renewal.
	fallbackRenewRetry = time.Hour
	fallbackRecordFile = "fallback.json"
)

type fallbackRecord struct {
	Release         string  `json:"release"`
	ValidatedUnixNS int64   `json:"validated_unix_ns"`
	Manifest        []Asset `json:"manifest"`
	Schema          Schema  `json:"schema"`
}

func (record *fallbackRecord) validated() time.Time {
	return time.Unix(0, record.ValidatedUnixNS)
}

// fallbackState is only accessed while holding the manager's refresh gate.
type fallbackState struct {
	loaded  bool
	record  *fallbackRecord
	renewAt time.Time
}

type idleCheckKey struct{}

// withIdleCheck marks a background check that no request asked for since the
// previous check, so it must not renew a cached fallback validation.
func withIdleCheck(ctx context.Context) context.Context {
	return context.WithValue(ctx, idleCheckKey{}, true)
}

func isIdleCheck(ctx context.Context) bool {
	idle, ok := ctx.Value(idleCheckKey{}).(bool)
	return ok && idle
}

// fallbackManifest validates release from its assets, reusing a cached
// validation for up to fallbackExpiry. It also returns when a demanded check
// should renew the result.
func (m *Manager) fallbackManifest(ctx context.Context, release string, cause error) ([]Asset, Schema, time.Time, error) {
	now := m.options.Now()
	m.loadFallback(now)
	if record := m.fallback.record; record != nil && record.Release == release && now.Before(record.validated().Add(fallbackExpiry)) {
		if now.Before(m.fallback.renewAt) || isIdleCheck(ctx) {
			slog.Debug("reusing cached fallback validation", "release", release, "validated", record.validated(),
				"renew_at", m.fallback.renewAt, "idle_check", isIdleCheck(ctx))
			return record.Manifest, record.Schema, m.fallback.renewAt, nil
		}
		manifest, schema, err := m.snapshotFromAssets(ctx, release, cause)
		if err != nil {
			m.fallback.renewAt = now.Add(fallbackRenewRetry)
			slog.Warn("fallback validation renewal failed; reusing cached validation", "release", release,
				"validated", record.validated(), "renew_at", m.fallback.renewAt, "error", err)
			return record.Manifest, record.Schema, m.fallback.renewAt, nil
		}
		return manifest, schema, m.storeFallback(release, now, manifest, schema), nil
	}
	manifest, schema, err := m.snapshotFromAssets(ctx, release, cause)
	if err != nil {
		return nil, Schema{}, time.Time{}, err
	}
	return manifest, schema, m.storeFallback(release, now, manifest, schema), nil
}

func (m *Manager) storeFallback(release string, now time.Time, manifest []Asset, schema Schema) time.Time {
	record := &fallbackRecord{Release: release, ValidatedUnixNS: now.UnixNano(), Manifest: manifest, Schema: schema}
	m.fallback.record = record
	m.fallback.renewAt = now.Add(fallbackRenewAfter)
	if path := m.fallbackPath(); path != "" {
		if err := m.writeFallback(path, record); err != nil {
			slog.Warn("persisting fallback validation failed; keeping it in memory only", "path", path, "error", err)
		}
	}
	return m.fallback.renewAt
}

func (m *Manager) writeFallback(path string, record *fallbackRecord) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("create fallback cache directory: %w", err)
	}
	if err := cache.WriteJSONAtomic(path, record); err != nil {
		return fmt.Errorf("write fallback record: %w", err)
	}
	return nil
}

func (m *Manager) fallbackPath() string {
	if m.options.FallbackCacheDirectory == "" {
		return ""
	}
	return filepath.Join(m.options.FallbackCacheDirectory, fallbackRecordFile)
}

// loadFallback reads the persisted record once; an invalid or expired record
// is removed.
func (m *Manager) loadFallback(now time.Time) {
	path := m.fallbackPath()
	if m.fallback.loaded || path == "" {
		return
	}
	m.fallback.loaded = true
	var record fallbackRecord
	if err := cache.ReadJSONBounded(path, &record); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			m.discardFallbackFile(path, err)
		}
		return
	}
	if err := m.validateFallbackRecord(&record, now); err != nil {
		m.discardFallbackFile(path, err)
		return
	}
	m.fallback.record = &record
	m.fallback.renewAt = record.validated().Add(fallbackRenewAfter)
	slog.Debug("loaded cached fallback validation", "path", path, "release", record.Release, "validated", record.validated())
}

func (m *Manager) discardFallbackFile(path string, cause error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("removing unusable fallback record failed", "path", path, "cause", cause, "error", err)
		return
	}
	slog.Info("removed unusable fallback record", "path", path, "cause", cause)
}

// validateFallbackRecord applies the checks of a fresh fallback validation
// under the current options, which may differ from those that wrote it.
func (m *Manager) validateFallbackRecord(record *fallbackRecord, now time.Time) error {
	if err := validateReleaseName(record.Release); err != nil {
		return fmt.Errorf("fallback record release: %w", err)
	}
	validated := record.validated()
	if record.ValidatedUnixNS <= 0 || validated.After(now) {
		return fmt.Errorf("fallback record validation time %s is invalid", validated)
	}
	if !now.Before(validated.Add(fallbackExpiry)) {
		return fmt.Errorf("fallback record validated at %s has expired", validated)
	}
	if len(record.Manifest) == 0 {
		return errors.New("fallback record has no assets")
	}
	prefix := placesAssetPrefix(record.Release)
	for _, asset := range record.Manifest {
		assetURL, err := url.Parse(asset.Href)
		if err != nil {
			return fmt.Errorf("fallback record asset URL: %w", err)
		}
		if err := validateTrustedURL(assetURL, m.options.AssetHost, true); err != nil {
			return fmt.Errorf("fallback record asset %s: %w", asset.Href, err)
		}
		if !strings.HasPrefix(assetURL.Path, prefix) || asset.PartitionID == "" || asset.RowCount <= 0 || asset.RowGroupCount <= 0 || asset.SizeBytes <= 0 {
			return fmt.Errorf("fallback record asset %s is invalid", asset.Href)
		}
		if err := validateBBox(asset.BBox); err != nil {
			return fmt.Errorf("fallback record asset %s bbox: %w", asset.Href, err)
		}
	}
	collection := collectionDocument{
		GeoParquetVersion: record.Schema.GeoParquetVersion,
		PrimaryGeometry:   record.Schema.PrimaryGeometry,
		TableColumns:      make([]tableColumn, 0, len(record.Schema.Columns)),
	}
	for _, column := range record.Schema.Columns {
		collection.TableColumns = append(collection.TableColumns, tableColumn(column))
	}
	schema, err := m.validateSchema(collection)
	if err != nil {
		return fmt.Errorf("fallback record schema: %w", err)
	}
	record.Schema = schema
	return nil
}
