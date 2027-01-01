# Live size-rejection comparison

Measured on 2027-01-01 on Linux arm64 with DuckDB 1.5.5, default limits and
fields, and a fresh cache per run. "Before" is commit `17eb8a4`, which used one
DuckDB instance per build. Bytes are received on all network interfaces during
the request, with nothing else deliberately running, so they include protocol
overhead. Each value is a single run, not a latency promise.

All squares lie in partition `00011` of release `2026-12-16.0`, whose footer is
3,166,495 bytes in 512 row groups.

| Square | Footer estimate (rows) | Outcome | Before | After |
| --- | --- | --- | ---: | ---: |
| `7/68/41` | 262,615-492,046 | Rejected from footer | over 18.7 MB, stopped after 50 s | 3.4 MB, 2.3 s |
| `9/275/167` | 71,099-206,259 | Rejected by bbox probe | 26.2 MB, 89 s | 1.6 MB, 11 s (footer known) |
| `9/270/166` | 0-101,428 | Served after bbox probe | 20.4 MB, 64 s | 20.4 MB, 68 s |

The two "After" rejections ran in one service, so the second reused the footer
fetched by the first; alone it would add about 3.2 MB. The served square started
cold in both cases: its probe added no transfer, because the build reused the
probed ranges.

## Dropping wrapped source bboxes

The served square spent half of its transfer on a second scan for source bboxes
crossing the antimeridian, whose condition Parquet statistics cannot prune. With
such bboxes treated as invalid, a cold build of `9/270/166` received 10.3 MB in
20 s instead of 20.4 MB in 68 s, with the same 984,460-byte output size. The rest
is mostly the 3.2 MB footer and the row groups overlapping the square.
