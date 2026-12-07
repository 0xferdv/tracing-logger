# Changelog

## 0.1.3 - 2026-12-07

### Added

- Add a standard-library `logging` bridge through `TracingHandler`, with preformatted
  ingress, `dictConfig`/`fileConfig` support, structured JSON extras, and opt-in
  root-logger installation/restoration.

### Fixed

- Keep internal diagnostics on the library's own `tracing_logger` logger without
  propagating to the root logger, so a root `TracingHandler` cannot re-ingest its own
  warnings and turn a successful run into `flush() == False` on hosts where the
  io_uring backend is unavailable.
- Prevent an asynchronous retry from applying a previous batch's completed-byte count to
  a newly submitted buffer, which could discard unwritten log bytes.
- Reject negative star widths, scalar arguments, and generic `Mapping` arguments before
  CPython can allocate oversized formatted messages.
- Replace colliding JSON dict members before rendering the replacement value so last-wins
  output is not rejected by a temporary budget overrun.
- Copy parent filters into an already-created child logger instead of returning it early.
- Prefer the writer lane with the most deliveries for top-level accounting so a dynamic
  filter cannot hide a record delivered by another lane.
- Retry only the unwritten suffix after partial writes; io_uring and IOCP now report
  completed bytes so short writes neither duplicate the prefix nor lose the remainder.
- Keep disk size and pending-buffer size separate so intermediate rotation-buffer flushes
  do not reset the accumulated file length.
- Bound size-rotation archive scanning and locking by `keep`, and ignore archive numbers
  whose successor cannot be represented instead of panicking or wrapping to `.0`.
- Reject `buffer_size` values above 16 MiB at construction time.
- Skip compression temporary files that still hold an active lease, even when older than
  one hour; builds without compression support no longer delete another build's temporaries.
- Treat a successfully hard-linked compression target as published even if temporary-name
  cleanup fails, preserving the plaintext source on the original error path.
- Publish compression-stripe lock state and owner PID in one atomic word, removing the
  `fork` window that could leave a child spinning on `locked=true, owner=0`.
- Reject Windows instance-lock files with multiple hard links and serialize acquire/release
  transitions without a fork-inheritable mutex.
- Accept Python's empty precision syntax (`%(message).s`) as precision zero and bound the
  worst-case expansion of repeated variable-length format fields.
- Query sink timestamp capabilities outside the sink-table mutex so user callbacks can
  safely re-enter sink configuration.
- Isolate panics from the final drop of replaced sink tables without discarding later
  queued records.
- Preserve Python fallback buffered records across external unlink, avoid duplicate BOMs
  when a second writer opens a stateful encoding, and keep path/lock keys stable across
  `chdir`.
- Make shutdown/prune cleanup retryable after `BaseException`, clear inherited writer TLS
  after `fork`, and discard failed writers retained for reclaim.
- Prevent logger-owner id reuse from misrouting `getChild`, publish global children only
  after filters are installed, and register explicit Runtime owners before publishing
  logger entries.
- Give async lifecycle control methods an independent bounded executor so shutdown and
  flush timeouts are not blocked behind asynchronous log traffic.
- Recognize dynamically added bare native sinks when Python-sink isolation is enabled.
- Reject symlink and reparse-point lock files, bind owner PID identification and Unix
  permission changes to the already-open handle, and cap owner-file reads.
- Keep a replayable pending buffer so an externally unlinked active log file is recreated
  instead of silently losing buffered records; IOCP now reuses the validated handle.
- Release shifted archive locks before `keep` cleanup so size rotation actually deletes old
  archives, including when the configured path is a bare relative file name.
- Count record-vector capacity in the queue byte budget and enforce the same limit in
  `BatchProducer` local buffers.
- Reject logging calls from every writer thread, not just the same logger's writer, which
  removes the cross-logger reentrancy deadlock.
- Reject replacement with an empty sink table instead of silently discarding records.
- Use unique `create_new` compression temporaries and no-replace publication so concurrent
  compression of the same archive cannot overwrite or delete another worker's result.
- Make compression slots, compression stripes and sink archive locks safe across `fork`,
  reset the child's inherited pending buffer, and keep instance locks reacquirable while
  preserving the parent's lock.
- Make every `acquire_instance_lock()` return an independent lease so a duplicate
  `release()` cannot free another holder's cross-process lock.
- Acquire the archive namespace lock whenever rotation is enabled, and publish rotated
  archives without replacing an existing target.
- Bound template width/precision and total padding, propagate precision parse errors, and
  stop caching prefixes when level names or sub-second timestamps can change.
- Use a monotonic window for rate limiting, preserve path reservations after shutdown
  timeouts or `BaseException`, and return the real result from async handler removal.
- Preserve empty records in `FileSink.write_block` and `ConsoleSink.write_block`.
- Keep sink replacement and timestamp-capture capability in one atomic snapshot.
- Continue a default `Sink.write_batch` after an individual write fails, while returning
  the first error for accounting.
- Isolate panics from both `close()` and `Drop` when removing sinks.
- Publish the final stopped state after a close timeout so later flush/close calls do not
  wait forever.
- Include retained metadata strings in queue byte-budget accounting.
- Reject zero-valued size-rotation archive suffixes such as `.0` and `.0.gz`.
- Restrict `.purging` cleanup to the active file's own namespace.
- Keep an explicit `TimeRotation(started_at=...)` schedule when opening an existing file.
- Retain path reservations and instance locks when shutdown times out with a live writer.
- Use unique path-owner IDs so same-name pruning cannot bypass conflict checks.
- Update shared instance-lock reference counts on direct `release()`.
- Route async control methods through bounded executors instead of asyncio's default pool.
- Honor `encoding_errors` in the native UTF-8 file sink and fall back for handlers that can
  produce non-UTF-8 bytes.
- Account for BOM and stateful encodings in Python size rotation.
- Escape isolated surrogates in JSON `extra` keys, observe runtime
  `logging.addLevelName()` changes immediately, and render JSON through a bounded writer
  before large Python allocations can occur.
- Accept Mapping-compatible `record.args`, including `UserDict`, and preserve successful
  Python fallback write prefixes when reporting batch failures.
- Refresh handler filters after publication, include control-executor waiting in caller
  deadlines, release exact registry-owned instance-lock leases, and serialize path-wide
  lock release with acquiring threads.
- Replace unmaintained `chrono` with `jiff` while preserving RFC 3339 output and
  DST gap/fold semantics. Bundle the platform time-zone database so Windows system
  time zones do not silently fall back to UTC.
- Remove all Rust `.unwrap()` calls and deny `clippy::unwrap_used` for future changes.
- Remove unreproducible Python throughput claims and document the supported Rust-only
  benchmark scope and commands.
- Enable loom model enumeration in Linux CI with `RUSTFLAGS="--cfg loom"`.
- Add independent regressions that require a real io_uring backend, a non-empty close race,
  observable rate-limit waiting, strict JSON parsing, and an exercised Python fallback.
- Add Linux-only `fork` regression coverage proving the child drops the parent's pending
  sink buffer instead of writing it twice.
- Align the native type stub with `after_fork` and string-name async handler removal.
- Document `extra` exception types and the lock-file side effect of `instance_lock=True`.
- Publish compression and rotation targets with real no-replace semantics on Windows and
  Unix; `std::fs::rename` no longer silently overwrites an existing archive.
- Track asynchronous write completions by slot offset, retain only the contiguous completed
  prefix, and truncate writes beyond a failed hole before retrying io_uring/IOCP batches.
- Reopen a missing or replaced active path before explicit flush/close, preserving buffered
  records instead of writing them into an unlinked inode.
- Bound replay buffers during persistent write failures and keep the writer alive after a
  failed close so a later close can retry the unwritten suffix.
- Reopen the validated Windows file handle with `ReOpenFile` for IOCP, bind Unix permission
  changes to the open handle, and always take the archive namespace lock for rotation.
- Resolve relative Rust file-sink paths at construction so `chdir` cannot switch the output
  file while retaining a lock from the old directory.
- Compute boundary rotation schedules from the target timezone's calendar, including DST
  gaps/folds and exact boundaries, and avoid unbounded catch-up loops for huge timestamps.
- Clean compression temporaries on handle/lock setup failures and cover no-replace publication
  on Windows as well as Unix.
- Flush and close every still-live retired sink table, deduplicated by sink identity, so a
  replacement cannot leave already accepted records buffered in an older table.
- Register producers against sink-table generations and defer removed-sink closes until all
  old-table producers have sent; full queues and failed closes remain retryable.
- Cancel pending closes when a sink is re-added, retain bounded retired-table snapshots for
  flush barriers, isolate barrier-table drops, and include pending-close failures in results.
- Finalize a temporarily drained asynchronous batch before starting its retry, including
  flush/sync/drop cleanup, and preserve untried FileSink batch records after intermediate
  write failures.
- Serialize Python shared-lock lease publication with path-wide release and charge control
  executor waiting against the caller's remaining timeout.
- Bound JSON formatting width/precision before CPython formatting and preserve last-wins
  semantics when distinct dict keys serialize to the same JSON key. Reject cyclic values,
  bound nesting depth, and cap per-dict collision-index metadata.
- Make repeated/concurrent stop barriers wait for the final writer result, stop consuming
  infinite `log_many` iterators after shutdown, and bound public `RecordBatch` buffers.
- Account for preformatted `String` capacity in queue memory budgets and enforce the same
  local byte limit for empty `BatchProducer` batches.
- Escape tracing targets and field names, and count only filtered events—not spans—in the
  layer's `filtered` metric.
- Add CI jobs for Python 3.13/3.14, MSRV 1.85, Miri pure-logic tests, dependency policy,
  and semver checks; package classifiers now name Windows and Linux explicitly.
- Add an explicit cargo-deny license/source policy, gate licenses in CI, and upgrade the
  yanked development dependency `pin-project-lite` to 0.2.19.

### Migration notes

- Custom sinks implementing `write_block` should split blocks with `block.split("\n")`,
  not `splitlines()`, to preserve empty records.
- A shutdown that times out while a writer is still alive now keeps the path reserved.
  The reservation is released after the writer exits or the runtime is finalized.
- Size archives named `<file>.0` are no longer treated as rotation archives.
- Rust `FileSink` resolves relative paths to absolute paths at construction. A later
  `chdir` no longer changes the active file or its coordination-lock directory.
- `RecordBatch::push` keeps its original signature and now records limit rejections in
  `RecordBatch::rejected()`; callers that need immediate success/failure can use the new
  `RecordBatch::try_push()` method.
- JSON output is limited to 32 MiB per record. Dicts with more than 65,536 unique members
  and containers nested beyond 128 levels use the existing bounded string fallback rather
  than emitting a partial JSON tree; cyclic list/dict values raise `ValueError`.
