# Fencegrain

Fencegrain is a single-node tenant key-value store for short-lived configuration and other values with absolute expiry. A committed transaction belongs to one tenant and has one generation. Each read uses a pair of coordinates: the transaction generation and the logical time. A connection can pin that pair and use it for multiple reads while other connections write or advance time.

## Start

The baseline targets Linux and Rust 1.91 or later. It uses the Rust standard library. No dependency downloads are needed to build an existing checkout.

```sh
cargo build --locked --offline
target/debug/fencegrain console ./data --strict < fixtures/workflow.fgscript
target/debug/fencegrain inspect ./data --files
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
| `GUARD key generation` | Attach a commit-time version predicate to the open batch. `generation 0` requires the key to be absent; a positive generation must be the visible head at commit. A duplicate guard is rejected. |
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

### Guarded batches

A batch may carry up to 512 `GUARD` predicates alongside its mutations. Each predicate witnesses a key as it was read before the batch was prepared: a positive generation pins the visible version, while generation `0` pins an absent key. Predicates are evaluated only at `COMMIT`, against the current cut, inside the single serialized durable-writer critical section. A rewrite by another connection, a deletion, or an expiry caused purely by clock advance all change the visible head and reject the batch with `ERR CONFLICT`; two batches that raced on the same witnessed version therefore cannot both commit. Guards are scoped to the batch tenant and may reference keys that the same batch also mutates.

Evaluation happens before any WAL append. A rejected guarded batch writes no log frame, spends no LSN or transaction generation, and leaves nothing for recovery to replay; after a reopen no row or other trace of it exists. The rejected batch, including its predicates and staged mutations, stays open on the connection so the worker can re-read the keys and retry with fresh guards. Predicates are an optimistic-concurrency mechanism and are never persisted: only the mutations of a committed batch become a transaction record.

## Disk lifecycle

The root contains `lock.fg`, `manifest.fg`, `wal.fg`, and independently checksummed immutable sorted tables. Each table part records key and generation bounds and extrema of finite deadlines. The manifest identifies published runs and the checkpoint coordinate. A flush synchronizes table files and the manifest before replacing the WAL. A crash between root publication and WAL replacement leaves valid covered records, which recovery checks and skips. An incomplete log suffix can be trimmed on a normal open. A complete corrupted frame or any referenced segment mismatch stops the open.

Compaction uses the current cut and all live pins while deciding which versions and shadow records to keep. It rewrites and publishes those records, then removes old managed artifacts. The report counts physical file lengths. The deferred release of a long pin can make its old bytes reclaimable in a subsequent compaction. Readers may operate against the last published in-memory state during disk persistence. Writes and checkpoint publication are serialized.

`inspect DIR` verifies an offline store under its directory lock without trimming or deleting. `--files` includes sizes and categories. `--read TENANT KEY` and `--scan TENANT PREFIX AFTER N` show what would be visible at the recovered cut. `--timeline AFTER_LSN N` pages through available WAL events with their raw byte spans and replay status. Timeline history is limited to the current WAL file. For inspect selectors, keys are raw UTF-8 command-line arguments.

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
