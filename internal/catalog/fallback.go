package catalog

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// UpstreamIssueURL tracks release-specific STAC documents answering 410 while
// their release is still current and its assets still exist.
const UpstreamIssueURL = "https://github.com/OvertureMaps/stac/issues/298"

const (
	s3ListType           = "2"
	s3MaxListPages       = 100
	assetPartitionPrefix = "part-"
)

// Footer is the metadata of one Parquet asset that the catalog would
// otherwise take from its STAC item and collection.
type Footer struct {
	RowCount          int64
	RowGroupCount     int64
	BBox              [4]float64
	Columns           []string
	GeoParquetVersion string
	PrimaryGeometry   string
}

// FooterReader reads only the Parquet footer of a trusted asset URL.
type FooterReader interface {
	ReadFooter(ctx context.Context, href string) (Footer, error)
}

type listBucketResult struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
	} `xml:"Contents"`
}

type listedAsset struct {
	partitionID string
	href        string
	sizeBytes   int64
}

type footerKey struct {
	href      string
	sizeBytes int64
}

// footerCache keeps footers of immutable assets, so repeated or retried
// fallback validations of one release only list the bucket.
type footerCache struct {
	mu      sync.Mutex
	footers map[footerKey]Footer
}

func (cache *footerCache) get(key footerKey) (Footer, bool) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	footer, ok := cache.footers[key]
	return footer, ok
}

func (cache *footerCache) put(key footerKey, footer Footer) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.footers == nil {
		cache.footers = make(map[footerKey]Footer)
	}
	cache.footers[key] = footer
}

// retain drops footers of assets no longer listed.
func (cache *footerCache) retain(listed []listedAsset) {
	keep := make(map[footerKey]struct{}, len(listed))
	for _, asset := range listed {
		keep[asset.key()] = struct{}{}
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for key := range cache.footers {
		if _, ok := keep[key]; !ok {
			delete(cache.footers, key)
		}
	}
}

func (asset listedAsset) key() footerKey {
	return footerKey{href: asset.href, sizeBytes: asset.sizeBytes}
}

// assetManifest builds the manifest and schema of release from the asset
// bucket listing and Parquet footers, without any release STAC document.
func (m *Manager) assetManifest(ctx context.Context, release string) ([]Asset, Schema, error) {
	listed, err := m.listAssets(ctx, release)
	if err != nil {
		return nil, Schema{}, err
	}
	footers := make([]Footer, len(listed))
	errorsByIndex := make([]error, len(listed))
	var waitGroup sync.WaitGroup
	for index, asset := range listed {
		waitGroup.Go(func() {
			if footer, ok := m.footers.get(asset.key()); ok {
				footers[index] = footer
				return
			}
			footer, err := m.options.FooterReader.ReadFooter(ctx, asset.href)
			if err != nil {
				errorsByIndex[index] = fmt.Errorf("read footer of %s: %w", asset.href, err)
				return
			}
			m.footers.put(asset.key(), footer)
			footers[index] = footer
		})
	}
	waitGroup.Wait()
	m.footers.retain(listed)
	if err := errors.Join(errorsByIndex...); err != nil {
		return nil, Schema{}, err
	}
	schema, err := m.footerSchema(footers)
	if err != nil {
		return nil, Schema{}, err
	}
	assets := make([]Asset, len(listed))
	for index, asset := range listed {
		footer := footers[index]
		if footer.RowCount <= 0 || footer.RowGroupCount <= 0 {
			return nil, Schema{}, fmt.Errorf("asset %s has invalid row metadata", asset.href)
		}
		if err := validateBBox(footer.BBox); err != nil {
			return nil, Schema{}, fmt.Errorf("asset %s bbox: %w", asset.href, err)
		}
		assets[index] = Asset{
			PartitionID: asset.partitionID, Href: asset.href, BBox: footer.BBox,
			RowCount: footer.RowCount, RowGroupCount: footer.RowGroupCount, SizeBytes: asset.sizeBytes,
		}
	}
	return assets, schema, nil
}

func (m *Manager) footerSchema(footers []Footer) (Schema, error) {
	first := footers[0]
	for _, footer := range footers[1:] {
		if !slices.Equal(footer.Columns, first.Columns) || footer.GeoParquetVersion != first.GeoParquetVersion || footer.PrimaryGeometry != first.PrimaryGeometry {
			return Schema{}, errors.New("asset footers disagree on schema")
		}
	}
	collection := collectionDocument{
		GeoParquetVersion: first.GeoParquetVersion,
		PrimaryGeometry:   first.PrimaryGeometry,
		TableColumns:      make([]tableColumn, 0, len(first.Columns)),
	}
	for _, column := range first.Columns {
		collection.TableColumns = append(collection.TableColumns, tableColumn{Name: column})
	}
	return m.validateSchema(collection)
}

func (m *Manager) listAssets(ctx context.Context, release string) ([]listedAsset, error) {
	baseURL := &url.URL{Scheme: httpsScheme, Host: m.options.AssetHost, Path: "/"}
	if err := validateTrustedURL(baseURL, m.options.AssetHost, true); err != nil {
		return nil, fmt.Errorf("validate asset listing URL: %w", err)
	}
	prefix := placesAssetPrefix(release)
	var assets []listedAsset
	continuation := ""
	for range s3MaxListPages {
		query := url.Values{"list-type": []string{s3ListType}, "prefix": []string{strings.TrimPrefix(prefix, "/")}}
		if continuation != "" {
			query.Set("continuation-token", continuation)
		}
		listURL := *baseURL
		listURL.RawQuery = query.Encode()
		page, err := m.fetchListing(ctx, &listURL)
		if err != nil {
			return nil, err
		}
		for _, object := range page.Contents {
			asset, ok, err := m.listedAsset(object.Key, object.Size, prefix)
			if err != nil {
				return nil, err
			}
			if ok {
				assets = append(assets, asset)
			}
		}
		if !page.IsTruncated {
			if len(assets) == 0 {
				return nil, fmt.Errorf("asset listing for release %q has no places partitions", release)
			}
			sort.Slice(assets, func(left, right int) bool { return assets[left].href < assets[right].href })
			for index := 1; index < len(assets); index++ {
				if assets[index].partitionID == assets[index-1].partitionID {
					return nil, fmt.Errorf("asset listing repeats partition %q", assets[index].partitionID)
				}
			}
			return assets, nil
		}
		if page.NextContinuationToken == "" {
			return nil, errors.New("truncated asset listing has no continuation token")
		}
		continuation = page.NextContinuationToken
	}
	return nil, fmt.Errorf("asset listing exceeds %d pages", s3MaxListPages)
}

func (m *Manager) listedAsset(key string, sizeBytes int64, prefix string) (listedAsset, bool, error) {
	assetPath := "/" + key
	name := path.Base(assetPath)
	if !strings.HasPrefix(assetPath, prefix) || path.Dir(assetPath)+"/" != prefix || path.Clean(assetPath) != assetPath {
		return listedAsset{}, false, fmt.Errorf("asset listing key %q is outside the places prefix", key)
	}
	if !strings.HasPrefix(name, assetPartitionPrefix) || !strings.HasSuffix(name, stacAssetPathSuffix) {
		return listedAsset{}, false, nil
	}
	partitionID, _, found := strings.Cut(strings.TrimPrefix(name, assetPartitionPrefix), "-")
	if !found || partitionID == "" {
		return listedAsset{}, false, fmt.Errorf("asset %q has no partition ID", key)
	}
	if sizeBytes <= 0 {
		return listedAsset{}, false, fmt.Errorf("asset %q has invalid size", key)
	}
	assetURL := url.URL{Scheme: httpsScheme, Host: m.options.AssetHost, Path: assetPath}
	return listedAsset{partitionID: partitionID, href: assetURL.String(), sizeBytes: sizeBytes}, true, nil
}

func (m *Manager) fetchListing(ctx context.Context, target *url.URL) (listBucketResult, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return listBucketResult{}, fmt.Errorf("create asset listing request: %w", err)
	}
	response, err := m.assetClient.Do(request)
	if err != nil {
		return listBucketResult{}, fmt.Errorf("request asset listing: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		upstreamErr := &UpstreamError{StatusCode: response.StatusCode, URL: target.String(), RetryAt: parseRetryAfter(response.Header.Get("Retry-After"), time.Now())}
		if err := closeResponse(response); err != nil {
			return listBucketResult{}, fmt.Errorf("%w; close response: %w", upstreamErr, err)
		}
		return listBucketResult{}, upstreamErr
	}
	body, err := readResponse(response, m.options.MaxResponseBytes)
	if err != nil {
		return listBucketResult{}, fmt.Errorf("read asset listing: %w", err)
	}
	var result listBucketResult
	if err := xml.Unmarshal(body, &result); err != nil {
		return listBucketResult{}, fmt.Errorf("decode asset listing: %w", err)
	}
	return result, nil
}

func (m *Manager) snapshotFromAssets(ctx context.Context, release string, cause error) ([]Asset, Schema, error) {
	slog.Warn("release STAC documents are gone; validating release from asset listing and footers",
		"release", release, "upstream_issue", UpstreamIssueURL, "error", cause)
	manifest, schema, err := m.assetManifest(ctx, release)
	if err != nil {
		return nil, Schema{}, fmt.Errorf("asset fallback after %w: %w", cause, err)
	}
	return manifest, schema, nil
}
