# ACL → GraphQL Migration Plan

This is the living plan and progress tracker for moving ACL's *domain knowledge*
into the GraphQL API of this service. Update it at the end of every work
session. Per-command design notes live in `docs/acl-migration/commands/<name>.md`
(created when that command is started) and the master list lives in
[`COMMANDS.md`](COMMANDS.md) (created in Phase 1).

## Goals / Non-goals

**Goal:** every piece of ACL domain knowledge (reading/setting ACNET devices,
node info, scaling, alarms, etc.) is reachable through the GraphQL schema, so
Python/Dart clients don't need ACL.

**Goal:** GraphQL schema must be normalized and consistent across query/subscription schemas.
- Avoid generic names like `acceleratorData` - use domain-specific names like `device` with nested fields
- Design for streaming: subscriptions should return periodic updates of the same structure
- New queries must follow GraphQL best practices for schema design
- **Abstract endpoint complexity**: With a top-level `device` field, resolvers determine where to retrieve data (e.g., `/devdb` for metadata, `/acsys` for live data) instead of requiring clients to know which endpoint to query

**Non-goals (do NOT port):**

- Language constructs: loops, conditionals, subroutines, variables,
  expression parsing, assignments of results to variables.
- Output redirection options.
- Report/format keywords. Instead, return the *data* in a GraphQL type and let
  clients format it.

## Constraints

- This service must **not** talk to the database. Anything that ACL gets from
  SQL must come from a gRPC service that owns DB access. When a command needs
  such data we (1) write a proposed `.proto`, (2) **pause** that command until
  the owning service implements it, (3) resume once the messages are
  available in `rust-grpc-lib`.
- Each command is finished (implemented, tested, documented) before the next
  one is started. Blocked commands are parked, not half-done.
- **API refactoring deferred:** We cannot refactor the existing API yet because clients are using the old interface. However, we must remember to clean up the API during the migration and ensure new queries follow GraphQL best practices.

## Existing schema we must fit into (as of this plan)

| Endpoint                     | Module                                                | Notes                                                                            |
| ---------------------------- | ----------------------------------------------------- | -------------------------------------------------------------------------------- |
| `/acsys` (+`/acsys/s`)       | [`src/graphql/acsys.rs`](../../src/graphql/acsys.rs)  | `acceleratorData` query & subscription, `setDevice`, plot configs, DPM via gRPC  |
| `/devdb`                     | [`src/graphql/devdb.rs`](../../src/graphql/devdb.rs)  | Device database (read-only)                                                      |
| `/unr`                       | [`src/graphql/unr.rs`](../../src/graphql/unr.rs)      | Node/device registry                                                             |
| `/tlg`                       | [`src/graphql/tlg.rs`](../../src/graphql/tlg.rs)      | Timeline generator                                                               |
| `/alarms`                    | [`src/graphql/alarms.rs`](../../src/graphql/alarms.rs)| Alarms                                                                           |
| others                       | `blm`, `bbm`, `faas`, `scanner`, `parameter_page`, `mi8_autotune` | Not expected to be ACL targets, but check for overlap          |

gRPC clients live in [`src/g_rpc/`](../../src/g_rpc) (one module per upstream).
Upstream hosts are configured via env vars and documented in the README.

## Design decisions to make per command

For every command, the design note answers:

1. **Operation kind** – Query (one-shot read), Mutation (changes state), or
   Subscription (continuous/triggered data)?
2. **Placement** – extend an existing type/field (e.g. add a selectable field to
   an existing return type) or add a new field/type? Which endpoint?
3. **ACL options** – which options map to GraphQL arguments, which are dropped
   (and why).
4. **Data sources** – DPM / ACNET / existing gRPC / **new gRPC (DB access)**.
5. **Return type** – structured data, never preformatted text.
6. **Errors/auth** – reuse patterns in [`errors.rs`](../../src/graphql/errors.rs)
   and [`auth_handlers.rs`](../../src/graphql/auth_handlers.rs); mutations
   need authorization.
7. **Test plan** – unit tests with mocked upstreams (follow the `*Api` trait
   pattern used by `unr` and `mi8_autotune`).

## Definition of Done (per command)

- [ ] Design note written and agreed.
- [ ] If DB needed: proto proposed, **service owner has delivered**, messages
      available (otherwise status = BLOCKED).
- [ ] Schema + resolver implemented.
- [ ] Unit tests for every ACL option we kept, plus error paths.
- [ ] Verified against ACL's actual behavior (edge cases noted in the design note).
- [ ] `cargo fmt`, `cargo clippy`, `cargo test` clean.
- [ ] README / schema docs updated (new env vars, new endpoints).
- [ ] Status updated in `COMMANDS.md` and the table below.

## Phases

### Phase 0 – Setup (this document)
- [x] Survey existing schema and gRPC layout.
- [x] Create this plan.
- [x] User provides ACL help text: [`intro_acl.cpp`](intro_acl.cpp) (25,376 lines).

### Phase 1 – Inventory (help text only)

File layout (so we never re-discover it): lines 1–4351 = intro (device spec
syntax, list specifiers, symbols, constants, expression operators, **intrinsic
function index**); 4358–4627 = alphabetic command index (`name - desc`);
4635–25375 = per-command help, entries separated by a `*----` rule and headed
`*<TAB>name : description`. Grep tip: the search tool's regex fails on that
header pattern; locate entries with the literal `^\*-{10,}` separators or by
searching for the literal command name plus ` : `.

- [x] Pass 1: classify every command from the index and the intro
      ([`COMMANDS.md`](COMMANDS.md)). Found that intrinsic functions, device-spec
      syntax and list specifiers hold much of the domain knowledge (see below).
- [x] Pass 2: read each PORT command's help text (from line 4635), record its
      options worth keeping/discarding and DB dependence in `COMMANDS.md`.
      Work in domain groups, not alphabetically.
- [x] Triage intrinsic function groups into GraphQL fields (see `COMMANDS.md`).
- [x] Decide DRF-vs-GraphQL-argument mapping for ACL device-spec qualifiers.
- [x] Categorize every command: **Port**, **Skip (language)**, **Skip
      (report/format)**, **Skip (I/O redirect)**, **Merge into existing**.
- [x] Group by domain (device read/set, node info, scaling, alarms, timing,
      archiving, …) to spot shared types and shared gRPC needs.

### Phase 2 – Rank
- [x] Score each "Port" command on: data source (DPM-only < existing gRPC <
      new DB gRPC), number of options, need for new types, mutation risk,
      streaming needs.
- [x] Produce the sorted list in `COMMANDS.md` with the easiest few flagged as
      **pilot commands**.
- [x] Identify the DB-dependent commands and cluster them so we can ask the DB
      service team for one batch of messages rather than many small asks.

### Phase 3 – Pilot (2–3 simple commands)
- [x] Implement the pilots end to end following the Definition of Done.
- [x] Retrospective: is the process, the per-command doc template, the module
      layout, and the testing approach still right? Update this plan.

#### Phase 3 retrospective (2026-12-21)

**Process.** The design-note-first flow worked: both pilots were small enough
that the note *was* the implementation plan, and the owner-decision log (D1–D28)
removed every unknown before code was written. Keep it. One friction point:
the Definition of Done's "verified against ACL's actual behavior" item could
not be done against a live ACL session (none available in this environment);
both design notes now record verification against the ACL help texts instead,
with the limitation stated. For Phase 4 commands, treat help-text verification
as the default and flag any command whose behavior can only be confirmed live.

**Per-command doc template.** The template used (operation kind, placement,
options kept/dropped, data sources, return type, errors/auth, test plan, open
items, verification) is right-sized — it forced the D-decision mapping to be
explicit and caught the `digitalControl`/`setDevices` redundancy question
(D28) early. Keep it; add the "Verification against ACL behavior" section as a
standard part of the template.

**Module layout.** `src/graphql/acsys/types.rs` for shared input/output types,
`api.rs` for the `*Api` trait, `tests.rs` for tests, and one
`docs/acl-migration/commands/<name>.md` per command all held up. The shared
`apply_settings` helper (used by both mutations) showed that sibling commands
in the same domain should share helpers from the start rather than after the
third duplication. No changes needed.

**Testing approach.** The `*Api` trait + `FakeDpmApi` mock pattern is
sustainable and cheap: adding a mutation required only new trait methods on
the fake. The post-pilot error-handling bug (all gRPC failures collapsed into
one message) argues for a standing rule in Phase 4: **every resolver test
suite must include at least one upstream-failure test per error path**, not
just the happy path and the length-mismatch case.

**Build environment.** `cmake` is unavailable on the pilot machine, so builds
use `--no-default-features` (drops `kafka`). This is fine for `/acsys` work
but Phase 4 commands touching `/alarms/s` subscriptions must be built with
default features in the devcontainer before being marked done.

### Phase 4 – Main loop (repeat per command in sorted order)
For each command: read its C source (only that command's files) → design note →
(proto if DB) → implement → test → document → mark done.
Commands needing a not-yet-available gRPC service are marked **BLOCKED**
and we continue with the next unblocked one.

### Phase 5 – DB-backed commands
- [ ] For each cluster, write `docs/acl-migration/proto/<service>.proto`
      proposal: request/response messages, pagination, error cases, which ACL
      SQL it replaces (quote the SQL in the proposal).
- [ ] Hand off to service owner; track in the table below.
- [ ] When messages land in `rust-grpc-lib`, bump the tag in `Cargo.toml`, add
      the client module under `src/g_rpc/`, add env var + README entry, and
      resume the blocked commands.

### Phase 6 – Wrap-up
- [ ] Cross-check: anything in ACL help not accounted for in `COMMANDS.md`?
- [ ] Remove duplicated/overlapping schema fields; final schema review.
- [ ] **API cleanup:** refactor `acceleratorData` into normalized `device` type with nested `reading` field; ensure all queries/subscriptions follow GraphQL best practices.
- [ ] Client migration notes (ACL → GraphQL cookbook for Python/Dart users).

## Progress tracker

*(Filled in during Phase 1/2. Statuses: TODO, DESIGN, BLOCKED-DB, IN-PROGRESS, DONE, SKIP.)*

| # | Command | Category | Complexity | Needs DB? | GraphQL shape | Status |
| - | ------- | -------- | ---------- | --------- | ------------- | ------ |
| 1 | `digital_control` (+ `on`/`off`/`reset`/… control strings) | PORT | 3 (Tier 1) | no (DPM) | `digitalControl` mutation | **DONE** (pilot #1; **possibly redundant** with `setDevices`, D28 — revisit post-migration) |
| 2 | `set_list` (batch set) | PORT | 2 (Tier 1) | no (DPM) | `setDevices` mutation; deprecate `setDevice` (D21) | **DONE** (pilot #2) |
| 3 | device-list filters (every command) | PORT | 4 (Tier 1) | devdb | `DeviceFilter` on `/devdb` + `/acsys` convenience (D10/D20/D24) | TODO |
| 4 | `ramp` | PORT | 8 (Tier 1) | no (DPM) | `startRamp`/`cancelRamp`/`rampProgress` (D14/D19) | DESIGN |
| 5 | `logger_get` | MERGE | 4 (Tier 2) | no (DPM logger) | `loggerData` query via D22 `logger` source | TODO |
| 6 | `restore` / `saverestore_get` | MERGE | 4 (Tier 2) | no (DPM sr) | `setDevices`/read with D22 `saveRestore` source | TODO |
| 7 | `delta_set`/`increment`/`decrement` | PORT | BLOCKED | no (DPM) | `deltaSet` | **BLOCKED-DB** (DPM delta TO-DO, D17) |
| 8 | `error_text` | PORT-DB | 3 (Tier 3) | devdb | `errorText`/`errors(filter:)` | TODO |
| 9 | `show` | PORT-DB | 6 (Tier 3) | devdb | `/devdb` `device(name:)` selectable fields | TODO |
| 10 | `node_info` | PORT-DB | 6 (Tier 3) | devdb | `/devdb` `node(name:)` + `nodes(filter:)` (D9) | TODO |
| 11 | `list`/`node_list` selection | PORT-DB | 4 (Tier 3) | devdb | `devices`/`nodes(filter:)`; format string not ported | TODO |
| 12 | `*_log` (audit/error/alarm/… history) | PORT-DB | 4 (Tier 3) | DB log svc | one generic paginated log query | TODO |
| 13 | `alarm_info`/`bypassed_alarms`/`alarm_log` filters+history | PORT-DB | 4 (Tier 3) | alarms svc | filters on `alarmsSnapshot`/`alarms` + alarm-history query | TODO |
| 14 | `alarm_clear`, `alarm_message` | PORT | privileged | alarms svc | `/alarms` mutations | TODO |
| 15 | save/restore (`save`,`sr_dir`,`sr_set`,`save_set`), DB records (`dbset`,`update_db_setting`,`download`,`fe_download_list`), setting history/log | PORT-DB | privileged | save/restore + devdb-write svc | new `/saverestore`, devdb writes | PORT-LATER |
| 16 | clock/TLG (`event_info`,`tlg_*`,`booster_turns`,`mdat_info`), `trigger` | PORT-DB | privileged | clock svc | `/tlg` + clock | **BLOCKED** (D27) / PORT-LATER |
| 17 | `beam_switch` | PORT-DB | privileged | beam-switch svc | new | PORT-LATER |
| 18 | node/process control (`ping`,`reboot`,`restart`,`clear`,`check`,`acnet_request`) | PORT-LATER | privileged | node svc | new | PORT-LATER |
| — | `read_struct`/`set_struct`, `read_field`/`set_field`, `status_list`, `nominal_mask`, `on`-family field access | SKIP | — | — | DRF + JSON object (D23) | SKIP |
| — | SDA (`sda_*`), report formatting, language constructs, I/O redirect | SKIP | — | — | — | SKIP |

## gRPC proposals outstanding

Includes **DPM** changes (D6) as well as DB-access services.

| Proposal | Needed by commands | Sent to | Status |
| -------- | ------------------ | ------- | ------ |
| DPM: typed data-source parameter — **D22 scope: `live`, `saveRestore{fileNumber or symbolic name}`, `logger{start,end[,node,accuracy]}`** (snapshot/db/memory deferred; sda obsolete) | `read` family, `logger_get`, `restore`, `saverestore_get` | DPM team | not yet drafted |
| **DPM TO-DO:** delta setting (`delta_set`/`increment`/`decrement`): apply a signed delta atomically, clamp to optional min/max, report normal/truncated/suppressed + actual setting/delta | `deltaSet` | DPM team | not yet drafted. **Blocks `deltaSet`.** |
| devdb: `device(name:)` selectable fields + `devices(filter:)` + `node(name:)`/`nodes(filter:)` + `errorText`/`errors(filter:)` | `show`, `list`, `node_info`, `error_text`, `DeviceFilter` | devdb team | not yet drafted |
| alarms: filters on snapshot/subscription + paginated alarm-history query + `alarmClear`/`alarmMessage` | `alarm_info`, `bypassed_alarms`, `alarm_log`, `alarm_clear`, `alarm_message` | alarms team | not yet drafted |
| DB log service: one generic paginated log query (time range + filter + pagination), one field per log | all `*_log` commands | DB team | not yet drafted |
| save/restore + devdb-write services (privileged) | `save`, `sr_dir`, `sr_set`, `save_set`, `dbset`, `update_db_setting`, `download`, `fe_download_list`, setting history/log | save/restore + devdb teams | not yet drafted. PORT-LATER. |
| clock/TLG service (being updated) | `event_info`, `tlg_*`, `booster_turns`, `mdat_info`, `trigger` | clock team | **BLOCKED** (D27) until the clock update lands |

## Open questions / decisions log

Decisions (full text and consequences in [`COMMANDS.md`](COMMANDS.md#decisions-from-the-project-owner-2026-12-11)):

- **D1** DRF covers `/raw /primary /scaled /string` → not ported.
- **D2** Device lists are typed GraphQL filter inputs.
- **D3** Auth = caller's JWT, validated by DPM (forwarded, not reimplemented).
- **D4** DPM does scaling → no conversion functions ported.
- **D5** DB/metadata → `/devdb`; live data → `/acsys`.
- **D6** Data sources (`<-`) are DPM's job; resolver passes a typed `@oneOf` source input (confirmed). Unsupported sources are a **DPM dependency**.
- **D7** Text-conversion qualifiers: DPM or client converts; not ported.
- **D8** All upstreams will validate JWTs (out of scope here).
- **D9** Node info goes in `/devdb`.
- **D10** Device lists: `/devdb` `devices(filter)` returns names, plus `/acsys` convenience fields that take a `DeviceFilter`, expand via devdb, then call DPM.
- **D11** DPM maps control command text → `digitalControl` passes text through.
- **D12** Alarm-block fields settable via DRF → no new API for `set` alarm qualifiers.
- **D13** `.STATUS` reads return decoded attributes → `check_status`/`status_list` are client-side.
- **D14** `ramp` is a server-side mutation (design TBD: long-running, cancel, JWT expiry).
- **D15** DPM covers `pendWait`; `check_if_node_up` and sequence number not needed.
- **D16** SDA is obsolete → removed everywhere.
- **D17** DPM does delta clamping → `deltaSet` is a pass-through, **blocked on a DPM TO-DO**.
- **D18** No dry-run anywhere.
- **D19** `ramp` = `startRamp` mutation + `rampProgress` subscription + `cancelRamp`.
- **D20** v1 `DeviceFilter` accepted (`names`, `namePattern`, `node`, `crate`, `slot`, `property`, `family`, `alarmList`, `userAlarmList` + and/or/not).
- **D21** Deprecate `setDevice`; add `setDevices` (name confirmed; matches `bypassAlarms`/`deleteDevices` convention).
- **D22** Data-source `@oneOf` has exactly `live`, `saveRestore{fileNumber or symbolic name}`, `logger{start,end[,node,accuracy]}`. `snapshot`, `database`, `memory` deferred to a future session.
- **D23** Value union is being generalized (PR in flight): ACNET-specific structures deprecated, replaced by arbitrary nested structures as a **JSON object**. All ACL constructs that name fields of an ACNET structure are **not ported** — DRF reaches them. Covers `read_field`/`set_field`, `read_struct`/`set_struct`, `status_list`, `nominal_mask`, and the `on`/`positive`/`negative`/`polarity`/`ramp_mode`/`toggle`/`turn`/`reset`/`increment`/`activate`/`deactivate` family. `read_struct`'s PORT-DB item (structure definitions on `/devdb`) is **dropped**.
- **D24** `DeviceFilter` expansion for mutations has **no cap** — full set of matching devices. Per-device results still required.
- **D25** Alarm snooze: support the extra snooze types (duration, end date). The GraphQL service will eventually support it; tracked as an alarms-service dependency.
- **D26** Alarm logging / "used" flags: **drop**. No API.
- **D27** Clock-event `trigger` and enable/disable are **in scope for later** — the clock system is being updated. Marked BLOCKED until its proto exists.
- **D28** `digitalControl` is **possibly redundant** with `setDevices` (DPM translates the command-string argument). Keep for now; revisit in the post-migration cleanup of redundant commands. Its extra arguments may justify keeping it — decision deferred.

Open questions are listed at the end of `COMMANDS.md`.

## Session log

- 2026-12-11: Plan created; existing schema surveyed.
- 2026-12-11: ACL help received. Pass 1 classification done in `COMMANDS.md`.
  Scope correction: ~300 commands but ~1,500 intrinsic functions; the functions
  and the ~10 list-specifier query languages (device, node, error, clock event,
  MDAT, user, program, console, switch) are where most DB-backed domain
  knowledge lives. Added them to scope.
- 2026-12-11: Owner decisions D1–D10 recorded. Pass 2 started: read 13 core
  device read/set command help entries. Result: most qualifiers vanish (D1/D7)
  and ~30 commands collapse into a few mutations (`digitalControl`, `deltaSet`)
  plus device-list handling. Pilots revised to `digitalControl`/`deltaSet`.
  Remaining ~25 commands in the group still to read (see `COMMANDS.md`).
- 2026-12-11: Owner answered D11–D15. Read 13 more commands (`read_field/struct`,
  `request_device`, `fill`, `copy`, `alarm_limit(_list)`, `set_field/list`,
  `enable/disable/bypass`, `trigger`). Outcome: only `digitalControl`,
  `deltaSet`, `setDevices` (batch), `ramp`, alarm snooze, clock trigger/enable and
  `read_struct`'s DB structure definitions survive as new API in this group;
  everything else is DRF, client composition, or skip. 7 commands in the group
  (`read_list`, `set_struct`, `on`-family, `increment`, `status_list`,
  `nominal_mask`) remain; most are expected to mirror ones already read.
- 2026-12-18: Owner answered D23: the value-union PR replaces ACNET structures
  with a JSON object reachable through DRF, so the remaining 15 commands in the
  device read/set group (`read_list`, `set_struct`, `on`-family, `increment`,
  `activate`/`deactivate`, `status_list`, `nominal_mask`) are **closed without
  reading** — all are ACNET-structure field access. **Device read/set group is
  complete.** `read_struct`'s PORT-DB item dropped. Next: other domain groups
  (alarms info/log, data stores, clock/TLG, metadata/DB, logs, node/process
  control), then Phase 2 ranking.
- 2026-12-18: Owner answered the last four open questions (D24–D27): no cap on
  filter expansion; snooze duration/date supported eventually; alarm logging
  flags dropped; clock trigger/enable deferred until the clock system update
  lands. **All open questions are now answered.** Next: pass 2 on the remaining
  domain groups, then Phase 2 ranking.
- 2026-12-18: **Pass 2 complete** for all remaining domain groups (alarms, data
  stores, clock/TLG, database/metadata, audit/history logs, node/process control)
  and **Phase 2 ranking done**. Findings recorded in `COMMANDS.md`; progress
  tracker and gRPC-proposals table filled in `PLAN.md`. Pilots confirmed:
  **#1 `digitalControl`**, **#2 `setDevices`** (both Tier 1, DPM-only, unblocked).
  `deltaSet` blocked on the DPM delta TO-DO (D17); clock/TLG blocked by D27.
  Next: Phase 3 — implement the two pilots end to end.
- 2026-12-18: **Phase 3 pilots implemented.** `digitalControl` and `setDevices`
  mutations added to `/acsys` (`ACSysMutations`), backed by a new batch
  `dpm::set_devices` helper. `setDevice` marked deprecated (D21). New input/output
  types and shared helpers in `src/graphql/acsys/types.rs`; 6 unit tests added.
  `cargo build`, `cargo test` (247 passed), `cargo clippy`, `cargo fmt` all clean
  (built with `--no-default-features` because `cmake` is unavailable for the
  default `kafka` feature on this machine). Design notes in
  `docs/acl-migration/commands/{digitalControl,setDevices}.md`. Next: pilot
  retrospective, then Phase 4.
- 2026-12-21: Owner flagged `digitalControl` as **possibly redundant** with
  `setDevices` (DPM translates the command-string argument), recorded as **D28**.
  Kept for now; revisit in the post-migration cleanup of redundant commands.
  Marked in `COMMANDS.md` (D28), `PLAN.md` (decisions log + progress tracker),
  the `digitalControl` design note, and the resolver doc comment.
- 2026-12-21: Fixed an error-handling bug in the batch-set helper. `apply_settings`
  previously collapsed **all** failures into `None`, so the `setDevices` /
  `digitalControl` resolvers reported every DPM gRPC error (timeout, auth
  rejection, internal error) as "DPM returned a different number of statuses".
  Now a gRPC failure surfaces as `DPM set failed: <tonic status>` and the
  length-mismatch message is reserved for the wrong-status-count case. Added a
  test asserting the two messages stay distinct. `cargo build`, `cargo test`
  (248 passed), `cargo clippy`, `cargo fmt` clean.
- 2026-12-21: Added GraphQL schema normalization goal to PLAN.md. Established that
  `acceleratorData` is a poor name for collecting data - better design would be
  `device` as top-level field containing device meta information and a `reading`
  field with latest reading. For subscriptions, clients get stream of results
  (reading field returns periodic updated data). **Key benefit**: With a top-level
  `device` field, resolvers determine where to retrieve data (e.g., `/devdb` for
  metadata, `/acsys` for live data) instead of requiring clients to know which
  endpoint to query. API refactoring deferred until clients migrate from old
  interface, but new queries must follow GraphQL best practices.
- 2026-12-21: **Pass 2 complete** for all remaining domain groups. Read help texts for:
  - **Node/process control**: `ping`, `acnet_request`, `check`, `reboot`, `restart`, `clear`, `pid_loop`, `exec_seq_file`, `run_dabbel`
  - **Database/metadata**: `node`, `node_list`, `oos_info`, `structure_info`, `phone_dir`, `user_info`, `console_info`, `switch_info`, `program_info`, `database_info`
  - **Audit/history logs**: `audit_log`, `beam_permit_log`, `console_log`, `cpld_log`, `downtime_log`, `event_log`, `node_audit_log`, `program_log`, `state_log`
  - **Clock/timeline/machine**: `clock_history_source`, `user_event`, `bpm_data`, `bpm_frame_data`, `bpm_tbt_trigger`, `lattice_data`
  - **Data stores**: `sr_set`
  
  All PORT command help texts have been read and recorded in `COMMANDS.md`. Phase 1 is now complete. Ready to proceed to Phase 3 (pilot implementation) or Phase 4 (main loop) as appropriate.
- 2026-12-21: Phase 2 checkboxes marked complete — the ranking work itself was
  finished on 2026-12-18 (see the "Phase 2: complexity ranking and pilots"
  section of `COMMANDS.md` and the 2026-12-18 session log entry); only the
  tracker in this document was stale. Next: Phase 3 retrospective, then Phase 4.
- 2026-12-21: **Phase 3 complete.** Retrospective written above (process, doc
  template, module layout, testing approach, build environment all confirmed
  workable; two standing rules added for Phase 4: help-text verification is
  the default when no live ACL is available, and every resolver test suite
  must include an upstream-failure test per error path). Added
  "Verification against ACL behavior" sections to both pilot design notes
  (verified against ACL help texts; no live ACL session available). README
  gained a "Batch device settings (`/acsys`)" section documenting
  `setDevices`/`digitalControl` and the `setDevice` deprecation. Next:
  Phase 4 main loop, starting with rank #3 (`DeviceFilter` expansion).
