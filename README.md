# Fencegrain

Fencegrain is a single-node tenant key-value store for short-lived configuration and other values with absolute expiry. A committed transaction belongs to one tenant and has one generation. Each read uses a pair of coordinates: the transaction generation and the logical time. A connection can pin that pair and use it for multiple reads while other connections write or advance time.

## Start

The baseline targets Linux and Rust 1.91 or later. It uses the Rust standard library. No dependency downloads are needed to build an existing checkout.

```sh
cargo build --locked --offline
target/debug/fencegrain console ./data --strict < fixtures/workflow.fgscript
target/debug/fencegrain inspect ./data --files
target/debug/fencegrain repair ./data --review
```

A server has one durable writer and serves independent TCP sessions. By default it announces a dynamically assigned loopback endpoint. Use an independent data directory for each instance.

```sh
target/debug/fencegrain serve ./data --bind 127.0.0.1:7400
printf 'GET atlas guard\n' | target/debug/fencegrain send 127.0.0.1:7400 --strict
```

The server accepts trusted clients on a loopback address. Tenant names isolate keys and history within the store. Access to the listener itself grants access to the protocol, including clock and maintenance commands. Each snapshot belongs to the connection that opened it and is released at disconnect.

## Wire commands

Commands and replies are UTF-8 line records. Operation names are uppercase. Blank lines and lines starting with `#` are ignored. Keys are case-sensitive UTF-8. Escape whitespace, percent signs, and any other byte using `%hh`. Values are hexadecimal bytes, with `-` representing a zero-length value. In deadline positions, `-` means permanent. Scan prefixes and continuation keys also use `-` for an unbounded prefix or missing continuation. To represent a literal hyphen as a prefix or continuation, pass `%2d`.

| Command | Effect |
| --- | --- |
| `BEGIN tenant`, `SET key deadline hex`, `DELETE key`, `COMMIT` | Stage one tenant batch and commit it. A duplicate key errors without replacing the staged mutation. An invalid stage leaves the current batch available. |
| `ABORT` | Discard the pending batch. |
| `PUT tenant key deadline hex`, `DEL tenant key` | Commit a single mutation. |
| `ADVANCE sample` | Durably advance the global logical clock when the sample is greater. The reply gives generation and effective time. |
| `GET tenant key`, `OGET tenant key sample` | Read one key at the current cut, optionally observing a sample as part of the operation. |
| `SNAP tenant`, `OSNAP tenant sample` | Pin the current cut, optionally observing a sample before acquiring it. The reply gives handle, generation, and time. |
| `SGET handle key`, `DROP handle` | Read through an owned handle or release it. |
| `SCAN tenant prefix after n`, `SSCAN handle prefix after n` | Read a page in key order. Use SSCAN with a fixed handle to continue under concurrent writes. |
| `DIFF before after prefix cursor n` | Compare two owned snapshots of one tenant. Each changed key emits its kind and both visible representations. |
| `EXPIRY tenant prefix through width` | Bucket the deadlines of presently visible heads over an inclusive future window. Permanent and later heads are reported separately. |
| `STATUS`, `USAGE tenant` | Read the current coordinate and resident version metrics. Tenant usage distinguishes retained bytes from visible values. |
| `FLUSH` | Persist the committed tail as a new sorted run and rotate the WAL. Time-only flushes advance the root without a new run. |
| `PREVIEW`, `COMPACT` | Compute version retention or publish a replacement run and report physical sizes before and after. |
| `RUNS`, `FILES`, `STARTUP` | Describe published runs, classify physical files, or report what happened at this process startup. |
| `PING`, `QUIT` | Test or close the connection. |

`OK READ` gives view generation and time, version generation and commit time, absolute deadline, and value. A miss uses `OK ABSENT` and both view coordinates. A scan header gives generation, time, row count, continuation and examined key count, followed by that many `ROW` records. The continuation is exclusive. Read pages have a 512-row and 4 MiB payload ceiling. The `DIFF`, `EXPIRY`, `FILES`, and `RUNS` header counts are the number of following lines. The bundled TCP client handles these boundaries.

Deadlines are absolute logical ticks. A value is absent at its exact deadline. After selecting the latest generation at or before the view, expiry or deletion masks all earlier generations of that key. Clock samples below the waterline leave the effective time at the waterline. WAL sequence numbers order clock records and transactions. Transaction generations advance only for committed batches.

## Disk lifecycle

The root contains `lock.fg`, `manifest.fg`, `wal.fg`, and independently checksummed immutable sorted tables. Each table part records key and generation bounds and extrema of finite deadlines. The manifest identifies published runs and the checkpoint coordinate. A flush synchronizes table files and the manifest before replacing the WAL. A crash between root publication and WAL replacement leaves valid covered records, which recovery checks and skips. An incomplete log suffix can be trimmed on a normal open. A complete corrupted frame or any referenced segment mismatch stops the open.

Compaction uses the current cut and all live pins while deciding which versions and shadow records to keep. It rewrites and publishes those records, then removes old managed artifacts. The report counts physical file lengths. The deferred release of a long pin can make its old bytes reclaimable in a subsequent compaction. Readers may operate against the last published in-memory state during disk persistence. Writes and checkpoint publication are serialized.

`inspect DIR` verifies an offline store under its directory lock without trimming or deleting. `--files` includes sizes and categories. `--read TENANT KEY` and `--scan TENANT PREFIX AFTER N` show what would be visible at the recovered cut. `--timeline AFTER_LSN N` pages through available WAL events with their raw byte spans and replay status. Timeline history is limited to the current WAL file. For inspect selectors, keys are raw UTF-8 command-line arguments. `--repair-plan` presents the same review as `repair --review`.

## Reviewing and confirming a tail repair

A damaged instance is reviewed offline before anything is cut. The review takes the shared directory lock, scans the WAL exactly as a recovery open does, and reports what a repair would discard without writing, renaming or deleting any file.

```sh
target/debug/fencegrain repair ./data --review
target/debug/fencegrain repair ./data --confirm STAMP
target/debug/fencegrain repair ./data --open
```

`repair DIR` (no option) is the same as `--review`. It prints `OK REPAIR PLAN` with `shape=clean` or `shape=half-frame`, the discarded and retained byte counts, the retained coordinate, and a `stamp` fingerprint of the durable state the plan was computed from. When the valid prefix ends in a committed batch, a following `BATCH` line names its LSN, generation, time, tenant and mutation count. A healthy store reports `shape=clean discard=0`.

`--confirm STAMP` reacquires the exclusive lock, rescans, and only trims when the freshly computed stamp equals `STAMP`. If another process advanced the clock, committed or flushed after the review, the stamp differs, the plan is stale, and the command fails with `CONFLICT` without touching disk; a new review is required. Confirming the same unchanged half-written tail again, or after it has already been trimmed, succeeds and reports `trimmed=0`. `--open` starts a store after a confirmed repair and refuses any remaining incomplete suffix instead of trimming it.

Only a suffix that is a strict prefix of the next frame is a half-write eligible for trimming. A complete frame with a bad checksum, or bytes that no longer begin with the frame magic, is reported as `CORRUPT` by both review and confirm and is never cut. A normal `console` or `serve` open trims a half-written tail on startup as before; use the review flow when the tail must be inspected first.

## Process faults and baseline verification

Run `console DIR --fault POINT` in a dedicated fixture directory. A fault synchronizes the intended artifact and exits before the ordinary response.
| Point | Exit | Durable condition |
| --- | --- | --- |
| wal-partial | 81 | A prefix of the next WAL frame |
| wal-synced | 82 | A complete WAL frame before in-memory publication or acknowledgement |
| sst-partial | 83 | A partial row in an unpublished segment |
| before-manifest | 84 | Candidate segment files before root publication |
| after-manifest | 85 | The new root with the previous WAL still present |
| manifest-partial | 86 | A partial manifest candidate beside the previous published root |

Run `sh scripts/verify.sh` in the Linux checkout. The public integration tests use fresh directories, real child exit/reopen, and independent loopback readers. Pass the built binary to `sh scripts/blackbox.sh` for the smaller process-only workflow.
