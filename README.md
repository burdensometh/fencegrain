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
| `ABORT` | Discard the pending batch. |
| `PUT tenant key deadline hex`, `DEL tenant key` | Commit a single mutation. |
| `ADVANCE sample` | Durably advance the global logical clock when the sample is greater. The reply gives generation and effective time. |
| `GET tenant key`, `OGET tenant key sample` | Read one key at the current cut, optionally observing a sample as part of the operation. |
| `SNAP tenant`, `OSNAP tenant sample` | Pin the current cut, optionally observing a sample before acquiring it. The reply gives handle, generation, and time. |
| `SGET handle key`, `DROP handle` | Read through an owned handle or release it. |
| `SCAN tenant prefix after n`, `SSCAN handle prefix after n` | Read a page in key order. Use SSCAN with a fixed handle to continue under concurrent writes. |
| `DIFF before after prefix cursor n` | Compare two owned snapshots of one tenant. Each changed key emits its kind and both visible representations. |
| `EXPIRY tenant prefix through width` | Bucket the deadlines of presently visible heads over an inclusive future window. Permanent and later heads are reported separately. |
| `EXPIREFEED tenant cursor n` | Page the **durable stream of actually expired versions** for one tenant. `cursor` is the last global event sequence read (`-`/`0` starts at the beginning); the header `next` is the cursor for the next page. Each `EVENT` line carries sequence, tenant, deadline, the expiring version's generation/commit time, the crossing clock coordinate and WAL LSN, escaped key, and the version's hex value. |
| `EXPIRYACK tenant seq` / `EXPIRYCURSOR tenant` | Persist and read the acknowledged position of the store-wide default consumer for a tenant. The cursor is durable in `cursors.fg` and monotonic; an ack must name an event of that tenant. |
| `EXPIRESUB name tenant` | Open or describe a named downstream subscription; replies with its persisted cursor (0 for a new name). |
| `EXPIREPOLL name tenant n` | Page expiry events from the named subscription's persisted cursor without advancing it. A subsequent `EXPIREACK name tenant seq` confirms processing and durably advances the cursor. |
| `EXPIREACK name tenant seq` / `EXPIRECURSOR name tenant` | Acknowledge a named subscription position or read its current cursor. Reconnecting with the same name resumes at the last confirmed sequence, including after a server restart. |
| `STATUS`, `USAGE tenant` | Read the current coordinate and resident version metrics. Tenant usage distinguishes retained bytes from visible values. |
| `FLUSH` | Persist the committed tail as a new sorted run and rotate the WAL. Time-only flushes advance the root without a new run. |
| `PREVIEW`, `COMPACT` | Compute version retention or publish a replacement run and report physical sizes before and after. |
| `RUNS`, `FILES`, `STARTUP` | Describe published runs, classify physical files, or report what happened at this process startup. |
| `PING`, `QUIT` | Test or close the connection. |

`OK READ` gives view generation and time, version generation and commit time, absolute deadline, and value. A miss uses `OK ABSENT` and both view coordinates. A scan header gives generation, time, row count, continuation and examined key count, followed by that many `ROW` records. The continuation is exclusive. Read pages have a 512-row and 4 MiB payload ceiling. The `DIFF`, `EXPIRY`, `EXPIREFEED`, `EXPIREPOLL`, `FILES`, and `RUNS` header counts are the number of following lines (`DELTA`, `BUCKET`, or `EVENT` records). An `EVENT` line is `EVENT seq tenant deadline generation committed_at observed_at lsn key value-hex`; the sequence is global and contiguous across tenants, while a tenant feed is the subsequence for that tenant. The bundled TCP client handles these boundaries.

Deadlines are absolute logical ticks. A value is absent at its exact deadline. After selecting the latest generation at or before the view, expiry or deletion masks all earlier generations of that key. Clock samples below the waterline leave the effective time at the waterline. WAL sequence numbers order clock records and transactions. Transaction generations advance only for committed batches.

## Expiry event stream

`EXPIRY` is a present-state histogram and cannot tell a downstream which keys actually became due. The expiry stream is the durable record of those actual expirations. A clock advance (including one observed through `OGET`/`OSNAP`) moves the waterline from `from` to `to`; for every key whose bounded head at the advance's generation is a put with a finite deadline in `(from, to]`, the store appends one `EVENT` to the append-only, checksummed `expiry.fg` log. A jump across several deadlines emits the events sorted by expiry moment (then tenant and key), each attributing the exact version that was effective at that expiry cut — its generation, commit time, deadline and payload.

Masking follows the same history rule as reads: if a newer version was committed before the old deadline was crossed — a renewal with a later or permanent deadline, or a deletion tombstone — that older deadline never produces an event. The event for the new head is emitted at its own deadline when a later advance crosses it.

Each event has a global, contiguous `seq` used as the consumer cursor. `EXPIREFEED tenant after limit` is a stateless pull: `after` is the last sequence already processed for that tenant and `next` is the returned page's last sequence. Named subscriptions add server-side acknowledgement: `EXPIRESUB name tenant`, `EXPIREPOLL name tenant limit` (reads from the persisted cursor without advancing it), `EXPIREACK name tenant seq` (durable monotonic commit in `cursors.fg`), and `EXPIRECURSOR name tenant`. A downstream that disconnects and reopens with the same name (or passes its last cursor to `EXPIREFEED`) continues exactly at the last confirmed position; unacknowledged pages are redelivered and `seq` is the deduplication key.

The stream is independent of the WAL and of sorted runs. A flush rotates the WAL and compaction rewrites and may drop expired versions and old histories, but `expiry.fg` is never rotated or rewritten by those operations, so recorded events remain readable. Production is idempotent by version identity `(tenant, key, generation)`: on open the store scans the WAL clock transitions and reconciles any transition whose events did not reach the log (for example the `wal-synced` crash exit between the durable clock frame and the event records), trimming a torn event tail first. A clock observation at or below the waterline is a held no-op and never creates a transition, so attempted rollback cannot regenerate events. The offline `fencegrain expiry DIR [--tenant T] [--after SEQ] [--limit N] [--cursors]` command opens and recovers the directory and prints the same stream and cursors.

## Disk lifecycle

The root contains `lock.fg`, `manifest.fg`, `wal.fg`, `expiry.fg`, `cursors.fg`, and independently checksummed immutable sorted tables. `expiry.fg` is the append-only expiry-event log and `cursors.fg` is the atomically published map of subscription acknowledgement positions; both are independent of WAL rotation and table compaction. Each table part records key and generation bounds and extrema of finite deadlines. The manifest identifies published runs and the checkpoint coordinate. A flush synchronizes table files and the manifest before replacing the WAL. A crash between root publication and WAL replacement leaves valid covered records, which recovery checks and skips. An incomplete log suffix (WAL or expiry event tail) can be trimmed on a normal open. A complete corrupted frame or any referenced segment mismatch stops the open.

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

Run `sh scripts/verify.sh` in the Linux checkout. The public integration tests use fresh directories, real child exit/reopen, and independent loopback readers. Pass the built binary to `sh scripts/blackbox.sh` for the smaller process-only workflow, or to `sh scripts/expiry_blackbox.sh` for the durable expiry stream, cursor resume, compaction-survival and crash-reconciliation workflow.
