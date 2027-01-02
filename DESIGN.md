# Overture caching container

## Status and scope

This document specifies the implementation. The native dependency, image build,
H3 filtering, worker cell/projection validation and bounded candidate query,
worker runtime/output validation, cache ownership/admission and keyed job
scheduling, the HTTP endpoint contract, GeoParquet writer compatibility, typed
command configuration, catalog validation, catalog observation, service wiring,
the CLI testing client, and the opt-in container harness are implemented.
Build a Go 1.27 HTTP service with ko. Query upstream Overture GeoParquet on S3
using DuckDB, return POIs for XYZ squares or H3 cells, and retain successful
squares and completed oversized tiles in a bounded disk LRU. H3 results are temporary compositions of at most
four squares. The initial dataset is `theme=places/type=place`; other
themes, historical release serving, arbitrary SQL, and distributed cache
coordination are out of scope. Remaining implementation work and feasibility
gates are in [TODO.md](TODO.md).

The native probe in `cmd/native-probe` is the first executable artifact. It
links the pinned DuckDB and H3 libraries, loads the pinned `httpfs` and
`spatial` extensions from ko static assets, and refuses DuckDB's automatic
extension installation and loading. The extension fetch script verifies
architecture-specific SHA-256 checksums before producing the versioned
DuckDB extension layout. The ko runtime is the digest-pinned
`cgr.dev/chainguard/glibc-dynamic` image, which supplies glibc, libstdc++, CA
certificates, and a non-root user. The native Linux arm64 prototype was built
and executed with no network and a read-only filesystem; amd64 remains the
required CI image gate.

The `internal/h3filter` package registers `h3_cell_contains(latitude,
longitude, requested_cell)` as a DuckDB chunk scalar UDF. It accepts explicit
`DOUBLE`, `DOUBLE`, and `UBIGINT` inputs, preserves DuckDB's default NULL-in/
NULL-out behavior, and applies the pinned H3 `LatLngToCell` operation at the
requested cell's resolution. Registration and execution errors are returned to
DuckDB; invalid coordinates and cells are not silently discarded. Bind the query
context before chunk execution so parallel callbacks share immutable context.

## Architecture

One container owns one writable cache directory and an exclusive process lock.
The service image includes an empty `/var/cache/overture` directory owned by
UID/GID 65532 with mode 0750, added as a deterministic layer after the ko build.
It supports running without a cache mount on a writable root filesystem;
the cache then lasts only as long as the container. Read-only root filesystems
require a writable cache mount.
The shared Go service handles catalog discovery, cache accounting, and work
admission. A bounded scheduler runs builds on one shared in-process DuckDB
instance through `github.com/duckdb/duckdb-go/v2`, with a fresh connection per
build. DuckDB's external file cache then reuses footers and other source ranges
across builds, within the memory limit. The instance opens on the first build;
a catalog version change or a fatal/internal DuckDB error retires it, and it
closes after its last build. Both instances exist while old builds finish.
The HTTP executable owns its listener, signals,
CLI configuration, and logging. There are no worker subprocesses or process-wide
resource-limit changes. Native failures can affect the host; DuckDB memory
settings are per instance rather than a total process RSS limit. Memory, thread,
and spill limits are per-worker values multiplied by `worker_count`, so a heavy
build can exhaust the budget of a concurrent one. Cancellation
uses query contexts and has no process-kill fallback.

### Public Go API

The module root exports `Options`, `DefaultOptions(cacheDir)`, and
`Open(ctx, options)`. Opening validates options, locks the cache, and starts
catalog observation without binding a socket or reading command configuration.
Options must start from explicit defaults; zero values are validated rather
than silently replaced. When `ExtensionDirectory` is empty, opening prepares
`httpfs` and `spatial` under `CacheDir/extensions` after acquiring the exclusive
cache lock. DuckDB's built-in `INSTALL` selects artifacts for the linked DuckDB
version and platform from `https://extensions.duckdb.org` and reuses existing
installations. Preparation explicitly loads both extensions before returning.
Signature verification remains enabled. Automatic installations do not enforce
the fetch script's exact SHA-256 pins; the script and bundled images retain them.
A caller-supplied directory bypasses managed preparation; the HTTP executable
continues selecting ko bundled assets when available. Query connections retain
explicit loading with DuckDB's implicit installation and loading disabled.

Preparation honors the opening context with a five-minute total timeout and
emits structured installation logs. Errors return from opening and release the
cache lock. Installed extensions persist across starts for offline reuse and
are outside tile-cache and scratch accounting. Extension downloads use DuckDB's
transport, independently of catalog and asset transports.
An optional caller-owned `CatalogClient` customizes STAC transport; `AssetCAFile`
selects a PEM trust bundle for DuckDB asset reads with verification enabled.

`Service.Catalog(ctx)` returns release/version/projection identity, selected
fields, serving limits, supported H3 resolutions/XYZ zooms, and attribution.
`Service.Get(ctx, TileRequest)` selects exactly one canonical H3 `Cell` or XYZ
`Square`. An omitted catalog version selects the current validated version;
an explicit version must match. Requests validate coordinates, minimum H3
resolution, and derived minimum XYZ zoom before upstream checks. Freshness and generation checks run before
building and before publishing the result to its caller. Typed limit and
catalog-change errors and public sentinels support `errors.As`/`errors.Is`.

`Tile` supplies an absolute, read-only `Path`, actual `SizeBytes`, digest, and
release/version/projection metadata. `Tile.Close` releases its pin; ordinary
H3 files are removed after their final holder closes. `Service.Close` rejects
new requests, cancels observation and builds, joins active work, releases all
outstanding tile leases, and closes the exclusive cache. Both closes are
idempotent. Context cancellation requires callers to still close the service.
Public entrypoints expose no internal-package types. The HTTP API remains
executable-owned.

Use `net/http`, `log/slog`, and `github.com/alecthomas/kong`; parse command flags
and environment overrides only in the HTTP executable. Keep catalog, cache,
query execution, and HTTP transport boundaries testable independently.

## Catalog identity and freshness

Discover the advertised release from the official
[Overture STAC catalog](https://docs.overturemaps.org/blog/2026/02/11/stac/).
Read release metadata and resolve the places assets to the official
[S3 release location](https://docs.overturemaps.org/getting-data/cloud-sources/).
Do not guess the latest release from lexicographic bucket listings. Metadata
uses HTTPS; actual feature reads use anonymous S3 access in `us-west-2`.

Expose two identifiers:

- `release`: the upstream release name, treated as opaque.
- `catalog_version`: release plus a digest of the canonical places asset
  manifest and relevant schema metadata. Ignore unrelated catalog timestamps.

The manifest contains sorted asset URLs and published object checksums or
versions where available. Pin every job to that manifest; never resolve a
mutable `latest` path inside SQL. The design assumes published release assets
are immutable. Detecting silent in-place S3 mutation without upstream manifest
changes would require object-level validation and is outside this contract.

The live hierarchy is captured under `testdata/stac/`: the root `latest`
pointer resolves to release `2026-09-23.1`, then to `places/place`, whose
collection resolves sixteen AWS Parquet partition items. The current STAC
items publish partition URLs, sizes, row counts, row-group counts, and spatial
bounds but no object checksum field. HTTP ETags are retained as conditional
validators, not treated as content checksums because the observed multipart
ETags are not portable digest identities. The fixture's canonical input hashes
the trusted URL manifest and the selected schema metadata, with the expected
digest recorded in `testdata/stac/version.json`.

`internal/catalog` revalidates the root latest pointer, selected release,
places catalog, collection, and every partition item under one timeout. It
accepts only HTTPS links on the configured catalog host and AWS asset host,
requires the published `theme=places/type=place` prefix, and ignores alternate
providers. Response bodies are bounded; ETags and Last-Modified values are
retained for conditional revalidation, and a `304` is accepted only when a
cached body exists. Release-specific STAC documents permanently return `410`
once their release has expired, so a `410` below the root drops the cached root
validators and immediately restarts the check from an unconditional root fetch
within the same refresh. Missing or incompatible collection metadata, selected
columns, partition links, bounds, or asset identities fail the refresh without
returning a prior snapshot.

Since January 2027 every release-specific STAC document answers `410` while
the root still advertises the release and its assets still exist
([OvertureMaps/stac#298](https://github.com/OvertureMaps/stac/issues/298)).
When the `410` persists after the root refetch, the service validates the
root's latest release from its assets instead: it lists the trusted
`release/<release>/theme=places/type=place/` prefix on the asset host (S3
ListObjectsV2 over HTTPS, paginated), takes partition IDs from
`part-<id>-…zstd.parquet` names and sizes from the listing, and reads row
counts, row-group counts, bbox statistics, top-level columns, and GeoParquet
`geo` metadata from each Parquet footer through the tile DuckDB pool. All
footers must agree on schema, and the same schema and bounds checks apply as
for STAC metadata. Footers of unchanged assets are kept in memory, also across
failed attempts, so renewals only list the bucket.

A fallback validation is reused for up to 36 hours instead of listing the bucket
on every check. The latest one is kept in memory and as atomic JSON at
`<cache_root>/catalog/fallback.json`, so a restart within that window becomes
ready without touching the asset host; a persisted record is revalidated
against the current release, asset host, and selected fields on load and
removed when unusable or expired. After 24 hours the validation is renewed only
under demand: a request whose snapshot is past that point starts a background
check while still using the current generation, and a scheduled check renews
only if some request arrived since the previous check. Idle scheduled checks
reuse the cached validation until it expires, after which a fresh fallback
validation is required as on a cold start. A failed renewal keeps the cached
validation and delays the next renewal attempt by an hour. The observer learns
the renewal time from `Snapshot.RenewAt`, which is zero for STAC snapshots.
The catalog version of a
fallback snapshot differs from that of the same release read from STAC, which
is treated as an ordinary manifest change. `stac.overturemaps.org/latest.ddb`
was considered and not used: it holds only per-type glob views, no per-file
metadata, and adds nothing to the root's latest pointer. Without a footer
reader (library use of `internal/catalog` alone) a repeated `410` fails the
check.

Catalog and projection identities use compact canonical JSON with sorted object
keys, contract-ordered arrays, and a trailing LF before SHA-256 hashing. The
catalog hash includes the release, selected asset provider, sorted manifest,
and validated schema; the projection hash includes ordered selected columns,
their resolved metadata, H3 and XYZ semantics, polar clipping, ID ordering,
and the GeoParquet writer revision.

`catalog.Observer` serializes state publication and coalesces overlapping
refresh callers onto one check; caller cancellation only detaches that caller.
Startup requires a successful complete validation. A successful validation is
shared by all catalog and tile requests for `catalog-poll-interval` (default
`24h`), and a background renewal runs when that window expires. Every renewal
revalidates the root latest pointer and full selected manifest using conditional
HTTP requests, detecting same-release manifest changes as well as releases.

During the additional `catalog-stale-grace` (default `24h`), requests can use the
last validated generation while a single background renewal runs. Network
failures, timeouts, HTTP 429, and upstream 5xx preserve that generation during
the grace period. Malformed or unsupported catalogs and other upstream HTTP
errors fence it immediately. Any newly observed release or manifest also fences
the prior generation before replacement validation; a failed replacement never
restores the old snapshot. With default settings, validation is usable for at
most 48 hours since the last successful check. Readiness checks and response
publication enforce expiry even without a running background poller.

Failed checks retry with exponential backoff starting at one minute, with up to
20 percent positive jitter and a one-hour cap including jitter. Valid upstream
`Retry-After` delta-seconds or HTTP dates impose a minimum retry time, even beyond
the cap. All requests share the retry cooldown, including startup failures;
success resets the backoff. Zero stale grace requires successful renewal at
expiry. Negative grace and overflowing freshness-plus-grace durations are
rejected. Freshness and retry state are per process and are not persisted;
only a fallback validation survives restarts, as described above.

A catalog manager serializes observations and publishes a generation atomically.
Once it observes a different advertised release or manifest, fence the old
generation immediately, even if validation of the new schema fails. Cancel old
builds, invalidate negative entries, and make old disk entries inaccessible.
Validate new asset paths, schema, selected columns, and geometry before marking
the new generation ready. Failed replacement validation returns `503`, never
fallback data. A change back to an older release is also a new observation, not
something to ignore. Queued callers and shared running builds use the captured
generation context, so fencing cancels obsolete work even after callers detach.

Before sending tile headers, apply the shared freshness policy after a build or
queue wait and compare its captured generation under the publication lock.
Discard obsolete results; return `409 catalog_changed` with the current version
when known. The same lock protects the final cache-hit generation comparison.
No old-generation response may begin after a change has been observed locally.
Already streaming responses retain their original version and may complete.
No service can promise detection of an upstream change after its last successful
check; freshness is bounded by the configured validation window, not a global
atomic snapshot.

Startup is unready until catalog validation succeeds. An expired generation or
a non-transient validation failure returns `503 catalog_unavailable`, including
on a cache hit. Persisted metadata helps recovery but never establishes
currentness by itself. Clients must compare versions, discard old tiles, and
refresh on resuming a session; the server cannot
revoke data already downloaded by a client.

Deterministic tests cover unavailable and malformed STAC documents, unsupported
schemas, same-release manifest changes, release rollback, cold-start validators
without cached bodies, cached tile hits, builds, and the final pre-header
catalog check. A persisted tile keyed by an older catalog version cannot satisfy
a request keyed by a newer version.

## HTTP contract

| Endpoint | Behavior |
| --- | --- |
| `GET /v1/catalog` | Apply shared catalog freshness; return release, catalog version, projection ID, selected fields, limits, supported H3 resolutions, supported XYZ zooms, and attribution links. |
| `GET /v1/tiles/places/{h3}?catalog_version=...` | Require the expected version; compose one H3 GeoParquet response from at most four squares. |
| `GET /v1/tiles/places/xyz/{z}/{x}/{y}?catalog_version=...` | Require the expected version; return one complete cached or built square GeoParquet file. |
| `GET /livez` | Supervisor is running. |
| `GET /readyz` | Catalog ready, workers healthy, cache writable, and resources available. |
| `GET /metrics` | Operational metrics, restricted by deployment networking. |

Reject a missing version or invalid query with `400`. XYZ coordinates are
canonical unsigned decimal integers with zoom 0–22 and X/Y below `2^zoom`.
Y increases southward. Invalid XYZ queries are rejected before catalog checks. Validate a canonical
lowercase hexadecimal H3 cell index, cell mode, and resolution 0 through 15;
resolution comes from the index. H3 requests below `min_tile_resolution` and XYZ requests below its derived minimum zoom return
`422` before any freshness check, version comparison, cache lookup, or job
admission. Other requests revalidate freshness and reject a different version
with `409` before looking up the tile.

Successful responses include `Content-Type: application/vnd.apache.parquet`,
`Content-Length`, a content-digest ETag, `Overture-Release`,
`Overture-Catalog-Version`, and `Overture-Projection-ID`. Send
`Cache-Control: no-cache, must-revalidate` so intermediaries must revalidate.
Do not enable stale-on-error caching. Evaluate `If-None-Match` only after the
catalog/version checks. Initially ignore Range and return the complete file
with `200`; range serving is not required. Return an empty, valid GeoParquet file
for a cell containing no POIs.

Errors are JSON with `code`, `message`, `retryable`, and known catalog context:

| Status | Code | Client action |
| --- | --- | --- |
| 400 | `invalid_request` | Correct parameters. |
| 409 | `catalog_changed` | Refresh catalog and discard old tiles. |
| 422 | `tile_too_large` | Request finer H3 cells or all covering square descendants at the suggested XYZ zoom. |
| 503 | `catalog_unavailable`, `capacity_unavailable`, `upstream_unavailable`, `server_shutting_down` | Retry with backoff; honor `Retry-After`. |
| 504 | `tile_timeout` | Retry later; this does not prove the tile is oversized. |
| 500 | `internal_error` | Report request ID; server logs the cause. |

Every response carries an `X-Request-ID`. A valid client-provided ID is echoed;
otherwise the server assigns a bounded process-local ID. HTTP failures are
logged with that ID and request metadata. Tile handlers admit a bounded number
of distinct tiles (`TileConcurrency`, default 2), and duplicate requests share
a slot; saturation for a different tile returns
`503 capacity_unavailable` with `Retry-After: 1`. The metrics endpoint exposes
only fixed-cardinality counters for total, catalog, tile, 4xx, 5xx, and
capacity-rejection requests, plus catalog readiness, last successful validation
Unix timestamp, and refresh success/failure counters. Complete tile responses
set a `30s` write deadline by default, configurable through `WriteTimeout`.
Shutdown rejects new requests, waits for accepted handlers to finish, and
returns the caller's deadline error if draining does not complete in time.

A size error includes the cell, resolution, `max_tile_bytes`, the failed limit
(`compressed_bytes`, `rows`, or `resolution`), and a suggested finer resolution.
For row/byte limits, `suggested_resolution = resolution + 1`; for resolution
rejections, suggest `min_tile_resolution`. The default minimum is H3 resolution
2, approximately 300–365 km across using average edge lengths, with geographic
variation. Configure it with `--min-tile-resolution` or
`OVERTURE_MIN_TILE_RESOLUTION` (0–15). Resolutions below the minimum always
return `422 tile_too_large`, even if cached; the catalog advertises only the
allowed resolutions. Resolution rejections need no negative-cache entry.

The same setting derives the minimum XYZ zoom from average H3 hexagon area
in square meters: `round(log2((2 * pi * 6378137)^2 / area_m2) / 2)`.
This selects the closest equatorial XYZ tile area on a logarithmic scale.
Clamp to zoom 0–22; explicitly map H3 minimum 0 to XYZ minimum 0 to allow all.
The default H3 minimum 2 maps to XYZ minimum 7. This global cutoff does not
vary by latitude. Coarser direct XYZ requests return `422 tile_too_large`
before freshness, version, cache, or admission work, even if cached. Internal
H3 source squares and cached ancestor reuse remain available below the cutoff.
`ZoomTooCoarseError` and `ErrZoomTooCoarse` expose this rejection to Go callers.

This is advice, not a guarantee the next resolution fits. At resolution 15,
return `can_refine: false` with no suggested resolution; clients must omit the
tile or use a deployment with different limits/fields. Never return truncated
POI data as a successful tile. Guidance tells clients to cover their viewport
or original cell with every intersecting finer cell and deduplicate POI IDs;
logical children alone do not guarantee coverage of a footprint.

## Go CLI testing client

Provide `cmd/overture-client` as a separate Go 1.27 binary in the same module.
It exercises the public HTTP API without importing server internals or requiring
DuckDB, S3 credentials, or a running local database. Use `net/http`, kong for
typed flags/environment configuration, and slog with `-v` for debug diagnostics.
Keep the HTTP client package reusable by integration tests; share wire types
with the server, but test serialized responses against independent fixtures.

Initial commands:

| Command | Behavior |
| --- | --- |
| `overture-client catalog` | Fetch and print catalog JSON, including version, fields, limits, and attribution. |
| `overture-client square <z> <x> <y> --output square.parquet` | Discover the current catalog, request one XYZ square, and save its complete response. |
| `overture-client tile <h3> --output tile.parquet` | Discover the current catalog, request one cell with its version, and save the complete response. |
| `overture-client tile <h3> --catalog-version <version> --output tile.parquet` | Send the supplied version unchanged, allowing stale-version rejection tests. |

Common flags are `--server-url` (default `http://localhost:8080`), `--timeout`
(default `60s`, covering the entire command), and `-v`. Use environment variables
prefixed `OVERTURE_CLIENT_`. Require an HTTP(S) server URL and a nonempty output
path for tile downloads. Reject invalid H3 or XYZ input locally. An optional
`--if-none-match` sends an ETag for conditional-request testing. A `304` reports
the result without creating or changing an output file; it does not assert that
an existing local file is valid. Initially perform no automatic retries or
refinement: expose the server's behavior directly for reproducible tests.

For a `200`, check media type, catalog version, projection identity when obtained
from discovery, and required headers. Stream to a temporary file beside the
destination, bounded by the catalog's byte limit and a client
`--max-download-bytes` safety limit (default 64 MiB; use the smaller limit).
Verify Content-Length, the advertised content digest, and Parquet opening/closing
magic before atomic publication. Standardize the server ETag as a quoted
`sha256:<lowercase-hex>` digest for this verification. These checks establish
transport integrity; full GeoParquet/schema validation remains an independent
reader's responsibility in integration tests. Refuse overwriting an existing
destination unless `--force` is supplied, and preserve it on any failed download.
Delete partial files on error or cancellation and report cleanup failures.

Write catalog JSON and tile-result JSON to stdout; write diagnostics to stderr.
Tile results contain HTTP status, H3 cell or a `square` object with `z`, `x`,
`y`, release, catalog version, projection
ID, ETag, downloaded bytes, elapsed time, and published path when applicable.
Never write binary Parquet to stdout. Bound error-response reads and display
structured API errors, including request ID and Retry-After when present;
malformed error bodies still report the HTTP status and a bounded diagnostic.

Exit codes are `0` for success/304, `1` for transport, integrity, filesystem, or
unexpected server failures, `2` for invalid CLI arguments or HTTP 400, `3` for
catalog change (409), `4` for oversized tiles (422), and `5` for temporary service
failure (503/504). On 409, show the current version and require an explicit new
invocation. On 422, print the suggested resolution and coverage guidance; at
resolution 15 explain that further refinement is unavailable. Do not silently
replace the requested cell with one child or claim logical children cover it.

Build both binaries with the normal Makefile build target and include CLI tests
in the normal test target. Container smoke tests use the CLI to discover a
catalog, download a tile, exercise ETag revalidation, and verify stale-version
and oversized-tile errors against controlled fixtures. The client is a local
testing tool; the server image need not contain it.

## H3 membership and projection

A POI belongs to a requested cell exactly when
`latLngToCell(latitude, longitude, requested_resolution) == requested_cell`.
The pinned implementation is exposed through the worker's DuckDB scalar UDF;
the callback uses DuckDB's chunk executor and keeps latitude/longitude order
explicit at the geometry-to-H3 boundary.

Use conservative cell bounds to push predicates into Overture `bbox` columns
before exact H3 evaluation. Account for curved edges, pentagons, poles, and the
antimeridian; split wrapped longitude intervals. Where conservative bounds
cannot be proved, scan a broader region rather than drop features. Bounds are
an optimization and never the membership rule. All cells, including pentagons
and cells spanning multiple icosahedron faces, use a spherical-cap envelope
around the H3 center, expanded by the greatest
center-to-vertex distance, one greatest boundary-edge distance, and a floating-
point margin. The complete boundary includes vertices inserted at face
crossings. Pole-crossing caps retain their latitude bounds and use a global
longitude range; only a cap covering the globe uses a global envelope. The
generated DuckDB predicate excludes NULL, non-finite, out-of-range, reversed-
latitude, and antimeridian-crossing (`xmin > xmax`) source bboxes. Tiles cover
only the valid-bbox subset. Places are points, so their bboxes do not cross the
antimeridian, and tiles beside it still contain points on their own side. There
is no full-source fallback scan for malformed bboxes.

The table-driven integration test compares selected IDs from pruned and
unpruned DuckDB queries over 50,000 deterministic point bboxes plus centers and
boundary vertices for ordinary, face-crossing, pentagon, polar, and antimeridian
cells. It also verifies NULL, malformed, and wrapped bbox exclusion.
The unpruned reference is restricted to valid bboxes. Run the performance
comparison with:

```text
go test ./internal/h3filter -run '^$' -bench BenchmarkCellMembershipPruning -benchtime=1x
```

One arm64 run took about 23.5 ms unpruned versus 2.1 ms pruned and reduced the
candidate count from 50,000 to 5 for the benchmark cell. These timings are
machine-specific; the candidate-count metric and equality test are the gate,
not a latency promise.

[H3 hierarchy](https://h3geo.org/docs/) has approximate geometric containment.
Clients refining an oversized cell must cover their viewport or original cell
footprint at the finer resolution, including intersecting boundary cells; simply
requesting its logical children can miss POIs. Deduplicate overlapping requests
by Overture `id`. The API uses direct point membership at each resolution, not
parent membership derived from resolution 15.

`--fields` selects top-level source columns in a canonical order. Default to
`id,geometry,names,basic_category`; require `id` and `geometry` in every projection.
Reject missing required fields, duplicates, unknown columns, and SQL expressions
at startup and on schema change. Retain nested structures as typed columns;
nested-path projections are deferred. Geometry, bbox, and coordinates needed
for filtering may be read internally even when not selected for output.

Quote validated column identifiers; bind scalar values. Only the supervisor
provides validated S3 asset lists and generated output paths. Clients cannot
supply SQL, S3 URLs, column lists, or filesystem paths. Retain source nulls and
types. Invalid/null/non-point geometries are an upstream data error, not silently
skipped records. The projection ID hashes ordered columns, resolved types,
geometry encoding, H3/XYZ membership, polar clipping, ID ordering, valid-bbox
eligibility, and writer-format revision.

## DuckDB query and bounded output

Validate the complete pinned manifest, then select only places assets whose
catalog bboxes intersect the requested square bounds. Selection retains
boundary-touching and antimeridian intersections, and all assets for global
bounds. Read the selected assets through DuckDB `httpfs`; retain projection
and row-level bbox predicate pushdown. One conjunction of overlap comparisons
lets Parquet statistics prune row groups; matching wrapped bboxes would need a
disjunction that reads `bbox` from many unrelated groups. Bbox
eligibility is included in projection identity so tiles built with older
fallback semantics cannot be served from cache under the new contract.
Convert geometry to the pinned DuckDB geometry type and
apply exact H3 membership. Materialize at most `max_tile_rows + 1` matching rows
in bounded worker scratch. `internal/worker` now builds this statement only
from the validated catalog manifest and projection, binds all URLs and scalar
values, rejects null or non-point geometries through the query, and materializes
the bounded result in a temporary table. If the extra row exists, reject
immediately without sorting or serializing the whole cell; otherwise COPY that
table as one complete zstd GeoParquet file. This row limit is an explicit
additional admission limit, not an estimate of compressed bytes. LIMIT avoids
full result materialization but does not guarantee cheap S3 scans or early
completion. If no catalog asset intersects, read only the first validated
asset's schema with `WHERE FALSE` and produce the same typed empty GeoParquet
output, including nested fields. This path may read remote metadata but does
not scan source rows.

Build logs report selected sources, elapsed time, executed scan profiles in
verbose mode, and diagnostic stages. Running square jobs continue caching after
their callers detach; abandoned queued jobs are canceled. Generation fencing,
shutdown, and tile deadlines cancel running queries. Cleanup and detached-job
failures are logged with tile identity.

For admitted rows, use DuckDB `COPY (SELECT <projection> FROM candidate)` to a
single staging file with `FORMAT PARQUET, COMPRESSION ZSTD`. Do not split output
into parts. Rows are sorted by ID; the ETag hashes the actual file. Use
`internal/geoparquet` to project geometry to WKB `BLOB` data (the production
query uses `ST_AsWKB`) and inject exactly one GeoParquet 1.1 `geo` metadata
value. The pinned DuckDB native `GEOMETRY` export currently writes GeoParquet
1.0 metadata, so native geometry columns must not be copied directly for this
output contract. The metadata declares the primary geometry column, Point
geometry type, WKB encoding, and WGS84 longitude/latitude semantics; omitting
`crs` selects the GeoParquet 1.1 default OGC:CRS84. Verify with Apache Arrow's
independent reader, including zero rows, zstd compression, raw WKB bytes, and
nested fields. Deterministic files are committed under
`testdata/geoparquet/`; plain Parquet containing WKB without metadata is
insufficient.

The primary early guard is `max_tile_rows + 1`. Reject before COPY if that
extra row exists; the probe is not a complete tile and is never retained.
COPY produces one complete file without modifying the host's resource limits.
Materialization and COPY share the instance's memory/thread/spill settings;
spill settings never change while builds run. The completed file is independently validated for
GeoParquet metadata, footer, schema, row count, and SHA-256 digest.

`max_tile_bytes` is a serving threshold, checked against actual completed file
size, including the footer; equality is allowed. It is not a hard write limit.
Retain complete oversized tiles in the bounded disk cache if actual-size
admission succeeds; return a size error instead of a path or HTTP payload.
If the file cannot fit, remove it and remember its size rejection. Invalid or
partial output is always removed. The cache never publishes unvalidated files.
Temporary output can exceed estimated reservations; filesystem quotas are the
physical disk bound. DuckDB memory limits, row limits, deadlines, and bounded
concurrency remain in effect but do not promise constant-time rejection or
bounded S3 transfer.

Output tests exercise exact-size equality, below-size rejection, high-entropy
single rows, cancellation/recovery, and unchanged host file-size limits directly
in-process. Service tests verify oversized-file retention and non-serving,
cache-capacity failures, subsequent rejection without rebuilding, and internal
reuse of retained oversized sources.

Deterministic worker benchmarks cover dense-city and sparse-region query
planning without contacting S3. Bbox correctness tests read Parquet fixtures
and compare against unpruned exact membership over valid bboxes, while
explicitly checking null/invalid bbox exclusion.
The HTTPS container fixture serves distinct partitions with range requests,
records asset requests/transfer bytes, and compares pruned output IDs against
an unpruned catalog. Verbose mode profiles the candidate materialization with
`EXPLAIN ANALYZE`, preserving the same bounded query and recording actual scan
projections, HTTPFS request/transfer statistics, and operator timings. The
[live Helsinki measurements](testdata/performance/2026-09-23.1-helsinki/README.md)
confirm selected-field projection and successful 300-second-deadline completion.
Historical fallback scans dominated the measured latency. The current service
excludes malformed bboxes and scans only valid overlapping bboxes. A fresh
Helsinki request took 10.9 seconds and received 6.8 MiB in 24 GETs, returning
identical output to the historical 185-second fallback request.
Any live upstream benchmark must report the
manifest asset bytes, rows examined, S3 transfer, query latency, COPY latency,
and whether rejection was caused by rows or compressed bytes. Neither the
deterministic benchmark nor a live result promises constant-time rejection or
constant S3 transfer.

### Rejecting oversized squares cheaply

Before an upstream square build, `internal/rowgroups` bounds the row count from
Parquet footer statistics. Each row group's edges cover the minima and maxima of
all four bbox columns. Groups strictly inside the square give a lower bound;
groups that intersect it, or lack usable statistics, give an upper bound:

- A lower bound above `max_tile_rows` rejects the square without reading rows.
- An upper bound within `max_tile_rows` builds the square directly.
- Otherwise a probe counts rows whose valid bbox lies strictly inside the square,
  reading only `bbox` and stopping at `max_tile_rows + 1`. A fitting square then
  builds on the same instance, which reuses the probed ranges.

The candidate row limit remains authoritative for squares that pass. Reported
row counts are lower bounds. H3 requests check every uncached source square this
way before downloading the first one. Squares derived from cached sources skip
the check.

Footers are read through DuckDB, so a following scan reuses them. Statistics are
stored as atomic JSON under `<cache_root>/rowgroups/`, survive restarts, and are
dropped when the catalog version changes. Each partition is fetched once per
version; failures are upstream errors and are not cached. Corrupt records are
removed and refetched. Statistics whose row or group counts contradict the
manifest are logged and treated as unknown, leaving the decision to the probe.

Both bounds rely on upstream bboxes enclosing their geometry, as bbox pruning
already does. Statistics cannot reveal rows with NaN or reversed bboxes, which
tiles exclude, so such rows could overcount a footer-only rejection. Compressed
size is not predicted: with default fields, 100,000 rows take about 5 MB, below
the 8 MiB limit. The
[live comparison](testdata/performance/2026-12-16.0-size-rejection/README.md)
records transfer before and after.

## Disk LRU and concurrency

`internal/cache` owns the cache root with a nonblocking OS lock, derives final
and staging paths from a SHA-256 cache key, and accounts byte/entry reservations
under one mutex. Its keyed scheduler bounds the worker queue, coalesces callers
for one key, detaches canceled callers, discards abandoned queued jobs, and
finishes running jobs without callers. It releases
reservations after build cleanup. It publishes a file and sidecar atomically,
maintains a doubly linked LRU with reader pins and obsolete-generation priority,
batches recency writes, and reconciles corrupt/orphan state at startup. Quota
reservation and negative-cache policy remain separate. `ScratchPool` enforces
deployment-wide scratch reservations with job cancellation. `NegativeCache`
accepts only constructed row/byte size proofs, persists each as an atomic JSON
record under `<cache_root>/negative/`, bounds them with an LRU, and retains
only the observed catalog version; transient failures have no insertion path.

Cache key: `(catalog_version, projection_id, query identity, size_policy_id)`.
The persisted identity field is `tile`, with a canonical `xyz/z/x/y` value or canonical H3 index for a retained oversized H3 file.
Old sidecars using `cell` fail reconciliation and are removed with their files.
The size policy hashes byte/row limits, the minimum resolution, derived minimum
XYZ zoom, mapping version, and selected
fields and an XYZ cache revision, preventing reuse across different admission
and rejection policies. Compression and writer revisions are part of projection identity.
Files live under hash-derived paths, never raw request paths.

Maintain an in-memory map and doubly linked LRU with persistent sidecar metadata
containing key, byte size, content digest, and last-access timestamp. Metadata is
written atomically; access-time persistence can be batched, so recency after a
crash is approximate. On restart, remove unfinished staging files, validate
sidecars/files, rebuild accounting, and enforce the quota before readiness.
Log corrupt entries and remove them; unexpected filesystem errors fail visibly.

`cache_max_bytes` bounds the sum of complete tile file lengths, including old
generations and pinned files. Before a build, reserve `max_tile_bytes` in that
budget and evict least recently used unpinned entries until the reservation fits.
Replace the reservation with actual size on atomic publication, admitting growth
under the cache mutex and evicting unpinned entries as needed. Reject files larger
than the entire budget without evicting existing entries. Evict obsolete
generations first. Open response files are pinned until transmission completes;
unlinked-but-open storage must remain accounted until the final reader closes.
If pinned files prevent admission, return `503 capacity_unavailable`.

Stage on the cache filesystem, sync completed data, rename atomically, and
publish metadata under the cache lock. Crash recovery removes orphan files or
metadata from interrupted publication. A second supervisor cannot share the
same directory; replicas use separate volumes and independently validate the
catalog.

Bound scratch/spill separately with `scratch_max_bytes`, per-worker allocations,
and a filesystem quota or size-limited volume. Provision disk for cache,
scratch, filesystem overhead, and metadata; logical file lengths are not physical
block usage. Bound metadata by `cache_max_entries`; reserve entry slots before
work as well. Staging reserves the expected output allowance; actual COPY output may exceed
that estimate before validation and cache admission. Delete/cancellation failures retain accounting and are logged/retried.

Coalesce simultaneous requests for the same key into one build. Bound workers
and the waiting queue; return `503` when full. Caller cancellation detaches that
caller. Discard queued work when no callers remain; after dequeue (including
reservation acquisition), finish work even without callers. Cancel running work
on catalog fencing/expiry, shutdown, or worker deadline. HTTP admission counts distinct
`(catalog_version, projection_id, query identity)` requests up to `worker_count`; callers
for an already admitted tile share its slot until their final handler finishes.
Each scheduled build rechecks positive and negative caches before starting
expensive work, preventing a stale miss from launching a duplicate build. Cancel
SQL through its context. Release
reservations only after cleanup. Bound slow-client write time so pinned files
cannot consume capacity indefinitely.

Deterministic cache tests cover exact byte/entry quota boundaries, pinned
capacity failures, parallel distinct-key admissions, last-waiter detachment,
abandoned queued jobs, detached publication, later reattachment, shared HTTP
admission, generation-key fencing, publication/storage failures, interrupted sidecar
publication, orphan cleanup, corruption, and restart accounting.

On an exact square miss, search ancestors from the immediate parent to zoom 0.
Use the nearest compatible cached ancestor with matching catalog, projection,
and size policy; otherwise build the requested square from upstream. Pin the
source throughout worker execution and filter by exact square membership.
Missing ancestors allow trying the next ancestor; other failures propagate.
Persist successfully derived squares under their own XYZ identity.

XYZ bounds use standard Web Mercator inverse projection. Longitude 180° is
normalized to −180°. West/north edges are inclusive; east/south edges are
exclusive, except the outer southern latitude boundary is included. Exact
point predicates therefore assign each in-range POI to one square. Upstream
bbox pruning includes longitude 180° when selecting the first column. Points
outside ±atan(sinh(π)) latitude are omitted.

H3 requests clip conservative H3 bounds to that latitude range and split
antimeridian intervals. Select the highest zoom whose complete conservative
cover contains no more than four distinct squares. Fetch those squares
sequentially through the normal square path and stop at the first failure.
Each H3 build performs at most four square fetches, counting cache hits; it
never substitutes children, retries another covering zoom, or queries upstream
H3 data directly. Completed oversized square files are valid internal sources.
A source row rejection, or a byte rejection without retained output, returns HTTP 422 for the original
H3 cell with existing refinement guidance and the offending square in the
message. Wholly polar cells return valid empty GeoParquet; empty output uses
a schema-only Parquet query against one validated source asset, without
scanning POI rows; STAC column types may be incomplete.

Pin completed source files while the worker applies exact H3 membership and
deduplicates POI IDs with `DISTINCT ON (id)` before final row/byte checks. Avoid
window-based deduplication: DuckDB 1.5.6 can assert in Top-N window elimination
while optimizing the membership predicates. Sort exported rows by ID for
stable repeated ETags. Pass absolute local source paths to the in-process build;
H3 compositions use at most four files. Square requests without local sources
retain upstream selection. Geometry, projection, COPY, metadata, and validation
contracts apply to both styles.

H3 orchestration runs outside worker slots. Square builds and final H3 assembly
share one bounded worker queue, including when worker-count is one. Coalesce
H3 callers through a reference-counted temporary result; do not publish H3
ordinary files or sidecars; completed oversized H3 files may be published. Cancel H3 work when its last caller leaves, on generation
fencing, shutdown, or its overall deadline. Temporary files remain in staging
until the final reader closes, then are deleted.

Reserve one per-worker scratch allowance during execution. Deduct the maximum
output allowance from DuckDB spill capacity. After H3 output completes, shrink
the reservation to its actual file size and retain it through the final reader
close. Queue, source fetches, and H3 assembly share one tile deadline. Successful
square source builds may finish caching after their H3 caller disconnects.

Proven final H3 row/byte rejections use the bounded negative cache. An oversized
source square is recorded only under that square; it does not prove that the
H3 output itself exceeds the limit.

Square errors contain `zoom`, `x`, `y`, `suggested_zoom`, `can_refine`, and the
failed limit (`rows`, `compressed_bytes`, or `zoom`). Zoom rejections suggest
the derived minimum; size rejections suggest the next zoom. Refinement requests
all descendants covering the original square at the suggested zoom, or all four
children when advancing one zoom. Zoom 22 is terminal for size rejections.
H3 errors preserve the H3 fields and resolution-15 terminal behavior.

Cache `tile_too_large` decisions in a separate bounded LRU, keyed identically and
persisted on disk inside the owned cache root. Entries have no TTL: a rejection
is deterministic for its key and stays valid until the catalog version changes.
The first observed version after startup, and every later version change, drops
entries recorded for any other version. At startup, load records ordered by
creation time, remove temporary, corrupt, misplaced, or invalid records with a
warning, and evict the oldest beyond `negative_cache_entries`. Lookup recency is
in memory only. Do not cache transient upstream/storage failures as size errors.
Catalog freshness checks still precede negative hits.

## Configuration and deployment

The dependency build pins are recorded in `build/versions.env`: Go 1.27.1,
ko 0.19.1, prek 0.5.4, DuckDB 1.5.5 through duckdb-go v2.10505.0, and H3
Go v4.5.0. Both Go modules pin golangci-lint v2.14.0 as a Go tool; the
pre-commit hooks run it with the shared configuration for formatting and linting.
The runtime image and DuckDB extension archives are pinned by digest/checksum;
the probe never installs extensions or downloads them at runtime.

`cmd/overturetunkki` starts the shared in-process service and its HTTP adapter.
All flags have `OVERTURE_` environment equivalents, and `-v` configures global
`slog` debug logging and query profiling. The Go API configures neither global
logging nor environment-derived defaults.

These defaults are starting points to validate with representative POIs.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--extension-directory` | managed download into cache | Explicit extension root bypasses installation; ko defaults to bundled assets. |
| `--asset-ca-file` | system trust | Optional PEM CA bundle for asset HTTPS. |
| `--listen` | `:8080` | HTTP address. |
| `--catalog-url` | `https://stac.overturemaps.org/catalog.json` | Trusted catalog endpoint. |
| `--catalog-host` | `stac.overturemaps.org` | Exact trusted catalog host, including an optional test port. |
| `--asset-host` | `overturemaps-us-west-2.s3.us-west-2.amazonaws.com` | Exact trusted places asset host, including an optional test port. |
| `--catalog-poll-interval` | `24h` | Shared catalog freshness and background renewal interval. |
| `--catalog-stale-grace` | `24h` | Additional serving time during transient catalog failures; zero disables grace. |
| `--catalog-timeout` | `30s` | Deadline for a complete freshness check, including a cold asset-footer fallback. |
| `--fields` | `id,geometry,names,basic_category` | Output projection. |
| `--max-tile-bytes` | `8388608` | Maximum complete zstd Parquet size, 8 MiB. |
| `--max-tile-rows` | `100000` | Additional early rejection threshold. |
| `--min-tile-resolution` | `2` | Sets the H3 minimum and derives the XYZ minimum (default zoom 7); coarser requests return `tile_too_large`; valid range 0–15, with 0 allowing all. |
| `--cache-dir` | `/var/cache/overture` | Exclusive writable cache root. |
| `--cache-max-bytes` | `10737418240` | Complete files plus reservations, 10 GiB. |
| `--cache-max-entries` | `100000` | Bounds file/metadata count. |
| `--scratch-max-bytes` | `2147483648` | Total worker scratch allowance, 2 GiB. |
| `--worker-count` | `2` | Concurrent DuckDB jobs. |
| `--worker-memory-bytes` | `536870912` | DuckDB memory limit per worker, 512 MiB. |
| `--worker-threads` | `2` | DuckDB threads per worker. |
| `--queue-capacity` | `32` | Waiting builds. |
| `--tile-timeout` | `5m` | Queue plus query deadline. |
| `--negative-cache-entries` | `10000` | Maximum persisted size rejections. |
| `--write-timeout` | `30s` | Maximum response transmission time. |
| `-v`, `--verbose` | `false` | Set default slog level to debug and record executed tile scan profiles. |

Reject nonpositive limits, unsupported fields, an unwritable cache, and
`cache_max_bytes < max_tile_bytes`. Require `id` and `geometry`, reject duplicate
or unknown fields, and reject malformed listen or catalog URLs. Validate
concurrency against deployment memory and scratch allocations; require
`scratch_max_bytes / worker_count > max_tile_bytes` to budget expected output and spill; temporary output may exceed the estimate; DuckDB memory
limits do not bound total process RSS. Use container memory/CPU limits in
addition. Log failures with structured request ID, catalog version, H3 cell,
duration, and error metadata, without credentials. Metrics cover catalog
changes/check failures, cache hits/misses, negative hits, eviction,
bytes/reservations, workers/queue, latency, cancellation, and size rejection.
Avoid H3 cells or release IDs as unbounded metric labels.

The `Makefile` exposes `lint`, `test`, `build`, `build-linux`, `image`,
`service-image`, `container-test`, `smoke`, and `hooks` targets. `lint` runs
`prek run --all-files`, including the pinned standard hooks and golangci-lint
through `go tool` in both Go modules; tests remain a separate
target. `build-linux` uses the pinned Go
container toolchain under Podman for Linux CGO artifacts. ko is a Go tool in
`build/tools/go.mod`, isolated from application dependencies; Podman runs it
in Linux and loads its image tarballs. No Docker daemon is required.
Linux and macOS `make test` fetch checksum-pinned platform extensions and run
all packages, including real spatial derivation and public API tests. Native
build/test cover the service, library, and client. GitHub Actions tests
amd64 and arm64 on Linux and macOS and gates
Linux images with smoke and lifecycle tests. CI caches host Go modules and
build results using both module checksum files, prek hook environments, and
golangci-lint results. Podman builds use a cached host directory mounted at
`/go`; `GO_CACHE_VOLUME` defaults to the local `overturetunkki-go` named volume
and can be overridden with an absolute directory created before building.
Caches are separated by runner OS/architecture and compatible toolchain and
configuration inputs. Lint and Podman build cache keys include source inputs,
with compatible restore prefixes to reuse work after source changes. Cache
hits still run every check and build; successful jobs save new caches.
Successful pushes to the default
branch build native amd64 and arm64 service images and publish their manifest
as `ghcr.io/fingon/overturetunkki/service:latest`. `image` and `smoke`
exercise the bundled native dependency probe. `service-image` packages the same bundled
extensions with the HTTP service. `container-test` is opt-in and runs a local
TLS STAC/asset fixture against the service image, first verifying readiness and
tile generation with the default cache and no cache mount, then with a read-only root,
writable bounded cache volume, concurrent requests, conditional responses,
release rollover, catalog and asset outages, failed-build recovery, and restart.
The pre-commit hook is installed with `make hooks`.

Pin Go 1.27, ko, the DuckDB Go driver/core, H3, extensions, and runtime image.
The [DuckDB Go client](https://duckdb.org/docs/current/clients/go/overview) uses
`database/sql`. [ko defaults to CGO disabled](https://ko.build/advanced/limitations/),
so explicitly build with `CGO_ENABLED=1` in a Linux builder with a compatible
C/C++ toolchain. Use a digest-pinned glibc runtime base with the required C++
runtime and CA certificates; verify linkage in the resulting image. Start with
native linux/amd64 builds; add arm64 only after native build/smoke verification.
Do not assume macOS ko invocation can cross-compile this native dependency set.

Package pinned `httpfs` and any required spatial extension artifacts into the
image via ko data assets or the pinned base. Load from a known read-only path;
bundled containers bypass managed runtime downloads. Verify H3 UDF registration
and GeoParquet output support against the pinned versions. Run as non-root with
a read-only root filesystem and writable cache/scratch mounts. Public Overture
S3 access requires no embedded AWS secrets. Restrict catalog asset URLs to the
configured trusted S3 bucket/prefix, including redirects and metadata links.

Graceful shutdown stops admission, drains HTTP within a deadline, cancels jobs,
cleans staging, persists recency, and releases the directory lock. Preserve
Overture/source attribution links in catalog responses and deployment docs.

## Verification and delivery

Provide Makefile targets for lint (`prek run --all-files`), test, build, image,
and container smoke tests. Enable prek hooks. Use table-driven Go tests with
`gotest.tools/v3/assert` and fixtures/goldens under `testdata/`. Run lint, tests,
and build for implementation changes; the opt-in `container-test` target gates
service-image changes without requiring live S3.

Required acceptance cases include release rollover during a hit/build/stream,
failed upstream checks, schema incompatibility without stale fallback, exact
byte-limit boundaries including footer, huge single rows, retained oversized tiles, unchanged host limits,
H3 boundaries/pentagons/poles/dateline, empty GeoParquet, selected nested columns,
negative invalidation, coalescing/cancellation, LRU pinning, disk exhaustion,
restart/crash recovery, and a ko image querying S3 without runtime extension
installation. Keep live upstream smoke tests separate from deterministic tests.
