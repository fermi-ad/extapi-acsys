# Review: `src/graphql/acsys.rs` and `data_stream/*` (error-reporting changes)

Findings are ordered by severity. Line numbers refer to the current tree.

## High

### H1. `seek_to_data_array` can spin forever — FIXED
[`src/graphql/acsys.rs`](../src/graphql/acsys.rs:761)

```rust
r.consume(len.saturating_sub(KEY.len()));
```

`BufReader::fill_buf` only reads from the inner stream when its buffer is empty. After this `consume`, 6 bytes (`KEY.len()`) remain buffered. The next `fill_buf` returns those same 6 bytes without reading more. `windows(6)` can't match, `len == 6`, `consume(0)` makes no progress, and the loop repeats.

- The loop never yields, because `fill_buf` on a non-empty buffer is immediately `Ready`. It pins a runtime worker.
- It triggers whenever the first buffered chunk doesn't contain `"data"`. That includes any body of 6 bytes or fewer, such as `[]` or `[ ]`.
- The "key straddles two chunks" intent is never achieved.

Fix: carry the last `KEY.len() - 1` bytes in a local `Vec`, consume the whole buffer, and search `tail + new bytes`. Alternatively, use a small incremental matcher.

### H2. EPICS "empty body" turns into an `Err`, which then poisons the ACNET result — FIXED (the `Err` itself; M4 below is still open)
After H1 is fixed, a body with no `"data"` key (for example `[]` from an unknown PV) reaches EOF. `seek_to_data_array` returns `UnexpectedEof`, and the `fail(...)` call at [`acsys.rs`](../src/graphql/acsys.rs:982) emits an `Err`.

The module docs ([`archive_race.rs`](../src/graphql/acsys/data_stream/archive_race.rs:163)) say a 2xx response with zero points is a valid "Empty" outcome. The race then does this:

- `EpicsErrored` + ACNET `Resolved(_)` reports the EPICS error ([`archive_race.rs`](../src/graphql/acsys/data_stream/archive_race.rs:383)).
- `Both` with `(Error, Resolved)` does the same ([`archive_race.rs`](../src/graphql/acsys/data_stream/archive_race.rs:296)).

So for an ACNET-only device with no data, or one that is genuinely not found, the client gets "EPICS archiver unavailable" instead of the empty or `NOT_FOUND` result ACNET gave.

Fix: make `seek_to_data_array` distinguish "EOF before key" (treat as empty) from a real I/O error. Add a test with a `[]` body.

### H3. `EndOnDate` never completes a device that reported a `StatusReply` — FIXED (see caveat)

Caveat: `EndOnDate` sits after `merge`, so it can't tell whether a fatal status came from the archive leg or the live leg. If the archive leg reports a fatal status (e.g. the NOT_FOUND the archive race synthesizes) for the *only* device but the live leg could still have delivered data, the stream now closes after that status instead of continuing with live data until `endTime`. Verify against DPM behaviour: does a device unknown to the logger but valid live exist in practice?

[`end_on_date.rs`](../src/graphql/acsys/data_stream/end_on_date.rs:81)

The `StatusReply` exemption keeps the item. A device is only removed from `remaining` when an item is empty after `retain` ([line 92](../src/graphql/acsys/data_stream/end_on_date.rs:92)). A device that returned a fatal status (not found, bad status) sends nothing more, so its ref_id stays in `remaining`.

With `endTime >= now` (a live leg exists), the stream never closes at `endTime`, because that device never "finishes".

Fix: when a retained item is a negative `StatusReply`, remove its `ref_id` from `remaining` and close if the set is empty. Add a test with two devices, where one gets a status reply and the other passes `end_date`.

### H4. Triggered plots silently drop device status errors
[`acsys.rs`](../src/graphql/acsys.rs:1368) (`prep_outgoing`):

```rust
out_chan.channel_data.retain(|v| !matches!(v.result, StatusReply(_)));
```

`handle_triggered` only appends `rdg.data` ([`acsys.rs`](../src/graphql/acsys.rs:1472)). It never sets `channel_status`, unlike `handle_continuous`. So:

- A device that DPM rejects (not found, no permission) never reports its error. The plot just never emits data.
- `apply_x_axis`'s "x-axis device returned a bad status" check ([`acsys.rs`](../src/graphql/acsys.rs:1309)) can never fire in triggered mode. A bad x-axis device yields empty `x_values`, every channel is truncated to 0, and nothing is emitted and no error is raised.

Fix: promote single-`StatusReply` replies to `channel_status` (as `handle_continuous` does) or yield an `Err`. Decide the intended triggered-mode semantics.

### H5. `DataMerge` empty-live-packet arm returns `Pending` without a waker
[`data_merge.rs`](../src/graphql/acsys/data_stream/data_merge.rs:228)

This arm logs a warning and then falls out of the `if let` with no `continue`. `live` returned `Ready`, so it has no waker registered. If `archived` is `None` or also `Pending` with no waker path, the code reaches `return Poll::Pending` and the task can stall. Every other arm ends in `continue`.

It is mostly masked today because `trim_stale_live_data` drops empty packets, but it's a latent hang.

Fix: add `continue;` to that arm.

## Medium

### M1. `ReconnectLive` retries deterministic data errors
`xlat_reply` ([`acsys.rs`](../src/graphql/acsys.rs:119)) emits `Err` for both transport failures and malformed payloads (`reading_to_reply`: missing timestamp, unsupported type, missing value). `ReconnectLive` treats every `Err` as a disconnect. A malformed reading interleaved with good data causes a reconnect every ~2 s, because any `Ok` item (including a `StatusReply`) restores `retry_available` ([`reconnect_live.rs`](../src/graphql/acsys/data_stream/reconnect_live.rs:156)).

Fix: only retry `tonic::Status` failures. Carry the failure kind, for example via an error extension or a wrapper enum. Consider restoring the retry token only on non-status data.

### M2. Clean close of the live stream is inconsistent and sometimes silent
- With `endTime = null` the docs say "return live data until the client closes it". If DPM ends the gRPC stream cleanly (as a restart may do), `ReconnectLive` forwards `None` ([`reconnect_live.rs`](../src/graphql/acsys/data_stream/reconnect_live.rs:185)). The subscription then `complete`s with no error.
- `handle_triggered` treats `dev_data` `None` as a silent `break` ([`acsys.rs`](../src/graphql/acsys.rs:1483)), but treats `tclk` `None` as an error.

Fix: decide whether a clean live close with no `endTime` is an error or a reconnect trigger, and apply it consistently.

### M3. `partition_point` on unsorted or mixed data
`DataMerge` already had this bug fixed (see the test at [`data_merge.rs`](../src/graphql/acsys/data_stream/data_merge.rs:886)). The same pattern remains in:
- [`trim_stale_live_data`](../src/graphql/acsys.rs:149): the predicate mixes `ts < start` with `!StatusReply`, so it isn't partitioned.
- [`flush`](../src/graphql/acsys.rs:1283) and [`prep_outgoing`](../src/graphql/acsys.rs:1361): synthetic `now()` status timestamps break the ordering.

Fix: use `retain` or a linear filter.

### M4. `race_archives` doesn't follow its own "ACNET is the sole authority" rule on errors
When EPICS errors, the race reports the EPICS error even if ACNET settled to `Empty` or `NotFound` (see H2 for locations). With EPICS unreachable (3 s timeout), every valid ACNET device with no data in range becomes an error. Previously this was a quiet empty result.

Fix: when ACNET resolves, prefer ACNET's verdict (`NotFound` status or empty sentinel). Log the EPICS error, or report it only if ACNET also failed.

### M5. `extract_next_object` swallows a mid-object EOF
[`acsys.rs`](../src/graphql/acsys.rs:799): `buf.is_empty()` returns `Ok(None)` even when `in_object` is true or `]` was never seen. A truncated body (a clean close short of the full payload) is reported as a normal end of data.

Fix: return `UnexpectedEof` unless `]` was seen.

## Low

- **L1.** [`ACSysQueries::accelerator_data`](../src/graphql/acsys.rs:224): `results[index]` panics if DPM returns an out-of-range index. This contradicts the "never panic" intent in the header comment. Use `get_mut`.
- **L2.** [`DataChannel::process_live_data`](../src/graphql/acsys/data_stream/data_channel.rs:84): the first packet into an empty buffer skips the 1000-item cap check. The test comment documents it as intentional, but the behavior is inconsistent.
- **L3.** [`filter_and_update_latest`](../src/graphql/acsys/data_stream/data_merge.rs:97):
  - `status == 0` falls through to the normal-data path and advances the watermark to a synthetic wall-clock timestamp, so later real data is dropped.
  - A fatal status also advances the watermark to `now()`.
  - The test named `..._without_advancing_watermark` asserts that it does advance.
- **L4.** `start_live` ([`acsys.rs`](../src/graphql/acsys.rs:1672)): the comment says "if we have archived data, we always check the timestamp", but a past `start_time` with `validate_timestamp == false` yields 0.0. The cutoff should arguably be `now` in that case.
- **L5.** `n_acquisitions` is ignored in `handle_triggered`.
- **L6.** [`epics_archived_data`](../src/graphql/acsys.rs:919): any 4xx (including 408/429) is mapped to a NOT_FOUND sentinel. Also, a shutdown from `race_shutdown` is wrapped as "EPICS archiver unavailable: subscription closed...".
- **L7.** `GroupScalars` [`Ready(None)` path](../src/graphql/acsys/data_stream/group_scalars.rs:206): if the pending buffer is empty it doesn't set `Done`, so the inner stream could be polled again.
- **L8.** `to_iso` clamps negative fractional seconds to 0. Edge case only.

## Suggested tests
- `seek_to_data_array` / `extract_next_object` with an `AsyncBufRead` that yields tiny chunks (key split across chunks, `[]` body, EOF mid-object). Use a timeout so a regression fails instead of hanging.
- `EndOnDate`: one device gets a negative `StatusReply`, the other passes `end_date`, and the stream must close.
- `DataMerge`: live stream yields an empty packet followed by data, with no archive.
- Triggered plot: a status reply for one channel, and for the x-axis channel.
- `ReconnectLive` + `xlat_reply`: a malformed reading must not trigger a reconnect.
- `ArchiveRace`: EPICS `Err` with ACNET `Empty` / `NotFound`.
