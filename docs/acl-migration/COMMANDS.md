# ACL Inventory (first pass)

Source: [`intro_acl.cpp`](intro_acl.cpp), lines 1–4627 (intro, intrinsic function
index, alphabetic command index). **This pass is based on one-line descriptions
only.** Every "Port" entry still needs its help text read (starting at line
4635) to capture options before design. Categories are tentative.

## Category codes

| Code     | Meaning                                                                         |
| -------- | ------------------------------------------------------------------------------- |
| **PORT** | Domain knowledge we must expose in GraphQL                                       |
| **PORT-DB** | As PORT, but data comes from the database → needs a gRPC DB-access service    |
| **PORT-LATER** | Real domain data but low priority (history/audit logs, niche hardware)    |
| **MERGE** | Behavior folds into another command's GraphQL field/arguments                    |
| **SKIP-LANG** | Scripting construct (flow control, variables, strings, math, scripts)        |
| **SKIP-IO** | Output/format/files/OS/host/GUI; client's job                                  |
| **SKIP-NO** | Deliberately not ported (e.g. raw SQL)                                         |

## Key finding: the plan was missing three big inputs

1. **Intrinsic functions (~1,500)** are where much of ACL's domain knowledge
   lives (device/node/scaling/alarm/clock lookups). They are *not* commands,
   but most of the DB-backed ones are exactly what clients need. See
   [Function groups](#intrinsic-function-groups).
2. **Device specification syntax** (property chars `: _ | & @ $`, `[n:m]`,
   `{offset:len}`, `@event`, `<-source`, `/qualifiers`) is the DRF problem. We
   already have DRF strings in `acceleratorData`; we must decide what ACL-only
   features map onto DRF vs. new GraphQL arguments.
3. **Device / node / error / clock-event / MDAT / user / program / console /
   switch *list specifiers*** are a query language over the DB. These become
   GraphQL **filter input types** (not strings) and are the biggest gRPC DB
   surface. See [List specifiers](#list-specifiers-query-languages).

## Commands

### Device access (read/set) — core, likely DPM-backed

| Command | Cat | Notes |
| ------- | --- | ----- |
| read, read_list, read_field, read_struct | PORT/MERGE | Merge with existing `acceleratorData`; gaps = `/source` (db, sr, sda, dl, snpmgr, memory), `/raw /primary /scaled /string`, enum/state text, array index/offset/length. Lists need device-list filters. |
| request_device, cancel_request | MERGE | Subscription lifecycle already covered by `acceleratorData` subscription. |
| ftp_read, snap_read | MERGE | Protocol choice is an argument/DPM concern. |
| check_status, status_list | PORT | Basic status attributes (on/off, ready/tripped, remote/local, polarity, ramp/DC) + scaling of status bits. |
| set, set_list, set_field, set_struct | PORT/MERGE | Merge with existing `setDevice` mutation; need lists, fields, structs. |
| delta_set, increment, decrement, fill, copy, ramp | PORT | Mutations. Client could do read+set, but atomicity/ramping are domain features. |
| on, off, reset, positive, negative, ramp_mode, polarity, toggle, turn, digital_control (+ `_list` variants) | PORT | One `digitalControl(devices, command)` mutation, needs control scaling lookup. |
| activate, deactivate, enable, disable | PORT | Device/clock event/param enable. Check which targets exist. |
| scan | PORT-LATER | Set one device while reading others; client orchestration likely. |
| table_device, timer_070, timer_event, step_motor, scope, multiwire, measurement_spec, camac, gas, gpib, crate, slot, madc | PORT-LATER | Specialist hardware. Inspect individually. |

### Alarms

| Command | Cat | Notes |
| ------- | --- | ----- |
| alarm_limit(_list), nominal_mask(_list) | PORT | Read/set analog limits, digital nominal/mask. |
| alarm_status, alarm_info, bypassed_alarms | PORT-DB | Overlaps `/alarms` endpoint; check for merge. |
| bypass, alarm_clear, alarm_message | PORT | Mutations; overlap with alarms service. |
| abort_alarm_log, alarm_edp_log, alarm_log | PORT-LATER | History queries (DB). |

### Data stores (history)

| Command | Cat | Notes |
| ------- | --- | ----- |
| logger_get, logger_get_array | PORT | Data logger reads; relates to existing archived data in `acceleratorData`. |
| saverestore_get, sr_dir, sr_set, save, restore, save_set, download, dbset, update_db_setting, fe_download_list | PORT-DB | Save/restore and DB setting records. Mutations are high-risk; do later. |
| sda_get, sda_config, sda_dir | PORT-DB | SDA data. |
| setting_history, setting_log | PORT-LATER | |

### Clock / timeline / machine

| Command | Cat | Notes |
| ------- | --- | ----- |
| event_info, trigger, tlg_control, tlg_info, tlg_load, clock_history_source, user_event, booster_turns, beam_switch | PORT | Overlaps `/tlg` and clock gRPC; check merges. |
| blm_data, blm_frame_data, bpm_data, bpm_frame_data, bpm_tbt_trigger, lattice_data | PORT | Overlaps `/blm`. |
| mdat_info | PORT-DB | MDAT frame info. |

### Database/metadata info (mostly "report" commands whose *data* we want)

| Command | Cat | Notes |
| ------- | --- | ----- |
| show, list | PORT-DB | Device info (name, description, units, properties, scaling, alarms…). Strong overlap with `/devdb`. |
| node_info, node_list, node | PORT-DB | Node queries + node operations. Overlap with `/unr`. |
| error_text | PORT-DB | ACNET error lookup by code/name. Candidate pilot (small). |
| oos_info, structure_info, phone_dir, user_info, console_info, switch_info, program_info, library_info(SKIP-IO), database_info | PORT-DB / PORT-LATER | Metadata lookups. |
| program_active_devices, find_program, program_status, java_current_apps, launch_service_scripts, current_locks, current_acl_scripts | PORT-LATER | Runtime/process info. |

### Audit and history logs (DB queries)

audit_log, beam_permit_log, console_log, cpld_log, downtime_log, error_log,
event_log, index_page_edit_log, java_app_exec_log, mecca_audit_log,
mecca_history, node_audit_log, oac_audit_log, program_log, state_log →
**PORT-LATER / PORT-DB**. Uniform shape (time-ranged log queries); design one
generic paginated log type, then add one field per log.

### Node / process control

ping, acnet_request, check, reboot, restart, clear, pid_loop, exec_seq_file,
run_dabbel → **PORT-LATER** (privileged mutations; need auth design). `wait` → SKIP-LANG.

### Not ported

- **SKIP-NO:** `sql` (raw SQL; each use of it in ACL is a hint for a typed gRPC call instead), `system`, `execute`, `call_proc`.
- **SKIP-LANG:** acl_option, assignment, break, case, change_device, comment_char, compare,
  continue, copy_variable, data_event, data_source, ftd, timeout (these set defaults → become per-request arguments),
  debug_point, declare, delete, delete_cache, cache_device_db_info, device_arg, device_list, do_while,
  else, elseif, endcase, endif, endloop, endswitch, endtry, endwhile, end_do_while,
  end_structure, exit, exitloop, fft, fit, force_error, gosub, goto, hash_map, if, import, input,
  loop, loopforeach, lock, unlock, monitor_script, on_error, on_event, parse_*, path,
  redimension, resize, resume_point, retry, return, script_alias, search, sort, stats, string_arg,
  str_*, structure, substring, swap, switch, timer, try, unescape, unlock, version, wait, while.
- **SKIP-IO:** alt_log_file, ch13_message, clib_info, cns_message, cnswin, file_info, find_in_file,
  fshare_info, ftp, ftp_plot, host_request, image_draw, library_info, log_device, mail, output,
  output_delimiter, output_value, plot2d, print, print_expr, process_file, read_dir, read_file,
  run, save_screen_image, shared_log_write, shot_log, snapshot_plot, tcp_request, url_display,
  web_log, write_file.

## Intrinsic function groups

Each group = candidate GraphQL query fields. DB = needs DB-access gRPC.

| Group (intro lines) | Examples | DB? | Likely GraphQL home |
| ------------------- | -------- | --- | ------------------- |
| Device oriented (2723–3040) | name, fullName, text, units, deviceType, deviceProperties, deviceNode, deviceSiblings, deviceFamilyMembers, deviceSsdn/Oid/Emc, deviceDefaultFtd, hasProperty… | yes | `/devdb` (`device(name:)` type with selectable fields) |
| Device search (3040–3060) | genericDeviceSearch, deviceNameSearch, deviceNodeSearch… | yes | `/devdb` `devices(filter:)` |
| Device scaling (3061–3140) | deviceRawToScaled, deviceScaledToRaw, devicePrimaryToScaled, deviceReadSetScaling, deviceStatusScaling, scalingTransformText, interpolation/multifunction tables | yes (constants) | **Conversions: not ported; DPM scales (D4).** Only the scaling *metadata* (transform numbers/text, status/control scaling info) is a candidate `/devdb` field. |
| Device alarms (3141–3216) | alarmStatus, analogAlarmLimits, analogAlarmText, digitalAlarmText, deviceAlarmList, getCurrentAlarms, user alarm lists | yes | `/alarms` / `/devdb` |
| Time (3217–3275) | stringToDate, timeAgo, supercycleLength | no | SKIP (client libs) except supercycle |
| Clock events (3276–3330) | eventInfo, clockEventDescription, tlgEventTimes, eventOccurrenceHistory, resetEvents | yes | `/tlg` |
| State events (3331–3343) | stateText, stateTextAll, stateOccurrenceHistory | yes | `/devdb` / `/tlg` |
| Save/restore (3344–3371) | saveFileInfo, oldest/newestSrFile, saveListNames… | yes | new `/saverestore` |
| SDA (3372–3386) | currentSdaFile, sdaFileDate… | yes | new |
| Node oriented (3387–3485) | nodeKeeper, nodeDescription, nodeStatus, nodeIpAddress, nodeType, isFrontendNode…, nodeDevices, camacCrateList, nodeMadcList, nodeDownloadLocations, genericNodeSearch | yes | `/unr` / new `nodes` |
| Console (3486–3542) | activeConsoles, consoleUserName, consoleClasses… | yes | low priority |
| Data logger (3654–3704) | loggerReadValues, loggerListInfo, whereDeviceIsLogged, deviceAverageForTimeWindow | yes | `/acsys` history |
| User info (3705–3733) | userEmail, userDepartment, userSettingClasses, genericUserSearch | yes | maybe `/users` |
| ACNET errors (3829–3843) | errorToString, acnetErrorCategory, isRetryableAcnetError, genericErrorSearch | yes | **small, good pilot** |
| Program (3844–3884) | meccaProject*, pageTitle, javaAppInfo, programMapping | yes | low priority |
| MADC / CAMAC / Rampcard (3885–3945) | madcDevices, crateDevices, rampcard* | yes | PORT-LATER |
| Misc (3946–4316) | beam permit/abort, BPM/BLM names, paramPage*, dpmServerNode, mdatFrame*, snapManager*, step motor, many others | mixed | case by case |
| DABBEL text generation (3734–3828) | buildDabbel* | no | SKIP-NO (device DB edit syntax; revisit if a device-editing API is wanted) |
| Strings/arrays/math/bitwise/hash/file/debug/cast | — | no | SKIP-LANG / SKIP-IO |

## List specifiers (query languages)

Each is a set of search terms joined by `/`, with `and`/`or`/`not`/parentheses
and comparators (`lt le gt ge ne`). These map to **typed GraphQL filter inputs**
(not strings), each needing a DB gRPC search. Sizes: device (~200 terms) ≫ node
(~35) > user (~25) > program (~20) > switch (~14) > error / console / clock
event / MDAT (~5–8 each).

Two families:
- **Device list specs** (intro lines 284–494): `file=`, `devices=`, `node=`, `family=`,
  alarm-list variants, save-list, parameter page, etc. Many resolve against DB.
- **Device query list specs** (495–764): DB field filters for `device_query=`.

## Suggested pilot candidates (unvalidated)

All DB-free or nearly so; confirm after reading their help text and C source.

1. `error_text` / `errorToString` / `genericErrorSearch` — tiny, pure lookup. Needs DB-backed
   errors table → good first test of the **gRPC proposal process** (though it blocks on the DB service).
2. `read` — **already ~80% present** in `acceleratorData`. Cheapest way to validate how ACL options map onto the existing DRF-based API, and what is truly missing.
3. `check_status` / digital control — validates status scaling + a mutation.

Since DB-backed items block on another team, **starting with `read` + `set`
(DPM-only) lets us make progress while the DB gRPC proposals are drafted.**

## Decisions (from the project owner, 2026-12-11)

| # | Decision | Consequence |
|---|----------|-------------|
| D1 | The DRF syntax already expresses `/raw /primary /scaled /string` and DPM understands DRF. | **Do not port** the data-format qualifiers (`/raw`, `/scaled`, `/primary`, `/volts`, `/common`, `/string`, and likely the property/array-index/offset-length/event/frequency qualifiers that DRF also covers). Clients pass a DRF string. Still to verify per qualifier: `/source=` (db, sr, sda, dl, snpmgr, memory) and the text-conversion qualifiers (`/date`, `/node`, `/acnet_error`, `/enum_value`, `/state_text`…) since DRF may not cover them. |
| D2 | Device lists are **typed GraphQL filter inputs**, not strings. | Each list-specifier family becomes an input type (e.g. `DeviceFilter`, `NodeFilter`) with and/or/not composition and comparators. Design once, reuse across commands. |
| D3 | Authorization: GraphQL clients carry a **JWT**; DPM already validates JWTs. | Mutations forward the caller's JWT to DPM (and other upstreams) rather than reimplementing ACL's console-class checks. **Mechanism already exists:** `forwarded_token(ctx)` in [`auth_handlers.rs`](../../src/graphql/auth_handlers.rs) forwards the caller's bearer token (empty string if absent); the service is zero-trust and every handler must call `with_auth`. New resolvers just call `forwarded_token`. Mutations that hit a non-DPM service need that service to validate JWTs too. |
| D4 | **DPM does the scaling.** | Drop all `deviceRawToScaled`-style conversion functions and the scaling-constant interpolation/multifunction table internals. We never fetch scaling constants for conversion. |
| D5 | Database/metadata → **`/devdb`**; live data → **`/acsys`**. | Default homes for every PORT item. Alarms/TLG/BLM endpoints stay as they are unless an item clearly belongs in them. |
| D6 | ACL's `<-source` / `/source=` syntax is a kludge that will be replaced. DPM supports only date ranges (logger) and `sr` (save/restore file number) today; DPM, **not the resolver**, must grow support for the other sources. | The resolver only passes a *typed* data-source parameter through to DPM. Unsupported sources are a **DPM dependency** (tracked like a DB gRPC proposal), not GraphQL work. **Confirmed:** model it as a `@oneOf` input (async-graphql `OneofObject`), not a bare enum, because sources carry different parameters. |
| D7 | Text-conversion qualifiers (`/date`, `/node`, `/ip_address`, `/acnet_error`, `/enum_value`, `/state_text`…): DPM converts, or Dart/Python clients translate. | **Not ported** in the resolver. |
| D8 | Other endpoints are being given JWT support by others. | Out of scope; assume every upstream validates the forwarded JWT. |
| D9 | Node information lives in **`/devdb`**. | Node queries go to `/devdb`; `/unr` is left as is (check for overlap before adding fields). |
| D10 | Device lists get **two entry points**: `/devdb` `devices(filter: DeviceFilter)` returns names, **and** `/acsys` gets convenience fields that take a `DeviceFilter`, expand it via devdb, then read/set through DPM. | `/acsys` resolvers need a devdb client (`DEVDB_GRPC_HOST`; those fields return `FEATURE_DISABLED` when it is unset, like plot configs). Design the expansion helper once and share it. Set-by-filter is high blast radius: needs a result cap and per-device results (a dry-run/preview was rejected, see D18). |

Round 2 (device read/set group, 2026-12-11):

| # | Decision | Consequence |
|---|----------|-------------|
| D11 | DPM maps control command **text** (`"on"`, `"reset"`, custom strings) to the raw value on a `.CONTROL` setting. | `digitalControl` passes the text through; no control-scaling lookup in this service. |
| D12 | DPM can set alarm-block fields (`.min`, `.max`, `.tol`, `.nom`, `.mask`, `.tries`, …) via DRF. | `set` alarm qualifiers, `alarm_limit` and `nominal_mask` (set side) need **no new API**: clients use `setDevice` with a DRF field. Still to read: whether their *read* side adds anything. |
| D13 | A `.STATUS` read returns **decoded attributes** (on/off, ready/tripped, remote/local, polarity, ramp/DC). | `check_status` / `status_list` are client-side comparisons over a normal read: **SKIP** (no new API). |
| D14 | `ramp` **is** a server-side mutation. | Needs a design for long-running work (see below). |
| D15 | DPM already covers `pendWait`. `check_if_node_up` and the front-end sequence number are **not needed**. | Drop all three. |

Round 3 (2026-12-11):

| # | Decision | Consequence |
|---|----------|-------------|
| D16 | The **SDA** data source is obsolete. | Remove `sda` from the data-source `@oneOf` and from every command that mentions it (`read`, `compare`, `sda_get`, `sda_config`, `sda_dir`, the SDA intrinsic functions, `/sda_case` and `/sda_set` list specifiers). Whole SDA group → **SKIP**. |
| D17 | **DPM does the clamping** for `delta_set`/`increment`/`decrement`. | `deltaSet` is a thin pass-through, **blocked on a DPM change** (a delta setting with optional min/max that reports normal/truncated/suppressed). Tracked as a DPM TO-DO in `PLAN.md`. This resolver does **no** read-modify-write. |
| D18 | **No dry-run.** | Drop `dryRun` / `/no_set` everywhere. D10's set-by-filter safeguards shrink to a result cap and per-device results. |
| D19 | `ramp` = **mutation + progress subscription**. | `startRamp` returns a ramp id immediately; a subscription streams progress; a cancel mutation stops it. Cancellation and JWT-expiry behaviour are still to be designed. |
| D20 | The proposed v1 `DeviceFilter` is accepted: `names`, `namePattern`, `node`, `crate`, `slot`, `property`, `family`, `alarmList`, `userAlarmList` with and/or/not. | Start there; add terms only when a command needs one. |
| D21 | **Deprecate `setDevice`; add `setDevices`** (confirmed name). | Matches the existing plural verb-first batch mutations (`acknowledgeAlarms`, `bypassAlarms`, `snoozeAlarms`, `deleteDevices`); nothing in the schema uses a `…List` suffix. Mark `setDevice` with `#[graphql(deprecation = "Use setDevices")]` and keep it working until clients migrate. `setDevices` is also the home for `DeviceFilter`-driven sets (D10). |
| D22 | DPM will support `live`, `saveRestore{fileNumber or symbolic name}`, and `logger{start,end[,node,accuracy]}`. | The data-source `@oneOf` input has exactly these three variants. `snapshot`, `database` and `memory` are **not** exposed now; add them in a future session if users still need them. |
| D23 | The GraphQL value union is being generalized: ACNET-specific structures are being deprecated (PR in flight) and replaced by arbitrary nested structures presented as a **JSON object**. | **All ACL constructs that name fields of an ACNET structure are not ported** — DRF syntax reaches them instead. This covers `read_field`/`set_field` (byte offset/length slices), `read_struct`/`set_struct` (named structure definitions), `status_list`, `nominal_mask`, and the `on`/`positive`/`negative`/`polarity`/`ramp_mode`/`toggle`/`turn`/`reset`/`increment`/`activate`/`deactivate` family. `read_struct`'s PORT-DB item (structure definitions on `/devdb`) is **dropped** — clients decode the JSON object themselves. |

Round 4 (2026-12-18):

| # | Decision | Consequence |
|---|----------|-------------|
| D24 | `DeviceFilter` expansion for mutations has **no cap** — it expands to the full set of matching devices. | Drop the "result cap" safeguard from D10/D18. Per-device results still required (a filter can match many devices; the client must see each outcome). Blast radius is accepted by the owner. |
| D25 | Alarm snooze: support the extra snooze types (duration, end date). The GraphQL service will eventually support it. | `snoozeAlarms` gains a snooze-type argument (duration and/or end date) once the alarms service exposes it. Tracked as an alarms-service dependency, not a blocker for the pilots. |
| D26 | Alarm logging / "used" flags (`analog_logging`, `alarm_used`, …): **drop**. | No API, no control string. Remove from scope entirely. |
| D27 | Clock-event `trigger` and enable/disable are **in scope for later** — the clock system is being updated. | Mark both **BLOCKED** until the new clock service's proto exists. No gRPC proposal drafted now; revisit when the clock update lands. |
| D28 | `digitalControl` is **possibly redundant** with `setDevices`: DPM already knows how to translate the command-string argument to the digital-control command, so `setDevices` can accomplish the same thing. | Keep `digitalControl` for now (it is pilot #1 and already implemented). **Revisit after the ACL migration is complete**: review all commands that turned out redundant. `digitalControl`'s extra arguments (e.g. `onlyIfNeeded`/`/check_status`) may give it enough flexibility to keep; the decision is deferred to the post-migration cleanup. |

### Effects on the inventory

- The `read` family reduces to: **list-filter input (D2) + array/offset handling already in DRF**
  → mostly a *device-list expansion* feature on `/acsys`, not new read semantics.
- `set`/`digital_control`/`on`/`off`/`reset`/… need no ACL qualifiers beyond DRF; the work is the
  command-to-DPM-setting mapping and the device-list filter, plus JWT pass-through (D3).
- Device scaling intrinsic functions: mostly **SKIP** now.

## Pass 2 findings: device read/set group (partial)

**Read so far:** `read`, `set`, `cancel_request`, `change_device`, `decrement`, `delta_set`,
`digital_control`, `digital_control_list`, `off`, `off_list`, `ramp`, `check_status`, `compare`,
`read_field`, `read_struct`, `request_device`, `fill`, `copy`, `alarm_limit`, `alarm_limit_list`,
`set_field`, `set_list`, `enable`, `disable`, `bypass`, `trigger`.
**Closed by D23 without reading (ACNET-structure field access → DRF/JSON object):** `read_list`,
`set_struct`, `on`, `reset`, `positive`, `negative`, `polarity`, `ramp_mode`, `toggle`, `turn`,
`increment`, `activate`, `deactivate`, `status_list`, `nominal_mask`. The owner confirmed these
all specify fields of ACNET structures, which the in-flight value-union PR replaces with a JSON
object reachable through DRF syntax. **The device read/set group is complete.**

After D1/D2/D7, almost every qualifier on these commands disappears. Every command shares the same
boilerplate: `/output`, `/no_cc`, `/verbose`, `/return_error`, and `x={variable}` result capture. None of it is ported.
What is left is small:

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| Device list / `/family` / `/whole` (every command) | **PORT** (D2/D10) | `DeviceFilter` on `/devdb`; convenience on `/acsys`. Family membership is DB data. |
| `read` `/source=` (db, sr, dl, snpmgr, memory; ~~sda~~ dropped by D16) | **PORT** (D6) | `@oneOf` input. `compare` revealed extra parameters: logger is `dl:{start}[:{node}:{accuracy_s}]`, memory has `[:{pool}\|{id}]`. **`sr:` also accepts symbolic names** (`last_big_save`) which need a lookup (`newestSrFile` family, devdb). |
| `read` `/pendWait` | **SKIP** (D15) | DPM covers it. |
| `read` `/check_if_node_up`, `/show_sequence_number` | **SKIP** (D15) | Not needed. |
| `read` `/waitNew`, `/noWaitNew` | **SKIP (verify)** | Almost certainly the DRF event (`@i` vs. `@e`…) that DPM already understands. |
| `read` `/obsolete` | **UNDECIDED** | Whether obsolete device names resolve is a devdb/DPM matter; check when designing `devdb` device lookup. |
| `read` `/show_timestamp` | **MERGE** | Timestamp is already in `DataInfo`. |
| `set` alarm qualifiers (`minimum`, `maximum`, `tolerance`, `nominal`, `mask`, `tries`, `ftd`, `event_1/2`, `limit_type`, `init_alarm_flags`) | **SKIP** (D12) | DRF field set through `setDevices`. |
| `set` control strings (`reset on off positive negative ramp dc toggle_* enable_alarm bypass_alarm enable_abort abort_inhibit enable/disable_display enable disable activate deactivate`) | **PORT, one mutation** | See below. The state-machine strings (`on`/`off`/`reset`/`positive`/`negative`/`polarity`/`ramp_mode`/`toggle`/`turn`/`activate`/`deactivate`) are ACNET-structure field access → **SKIP** (D23); only the plain control strings (`enable`, `disable`, `enable_alarm`, `bypass_alarm`, `enable_abort`, `abort_inhibit`, `enable_display`, `disable_display`, `dc`, `ramp`) remain as `digitalControl` command text. |
| `set` file/binary/hex/decimal/byte-swap/`source=memory` | **SKIP** | Client concerns. |
| `set`/`delta_set`/`increment`/`decrement` `/no_set` | **SKIP** (D18) | No dry-run. |
| `delta_set`, `increment`, `decrement` | **PORT, BLOCKED on DPM** (D17) | Pass-through to a DPM delta setting with optional `minimum`/`maximum`. Result per device: `{device, actual setting, actual delta, status ∈ normal/truncated/suppressed}`. These are the only places ACL returns "truncated/suppressed", so keep that status in the result type. |
| `ramp` (`time`, `step_size`, `step_delay`, `flattop_length`, `ramp_back`, `max_step_size`, `monitor_device`) | **PORT** (D14, D19) | `startRamp` mutation → ramp id; `rampProgress(id)` subscription; `cancelRamp(id)` mutation. Two methods: by duration (`time` + `max_step_size`) or by `step_size` + `step_delay`; optional `flattop_length` + `ramp_back`; `monitor_device` is polled to know when a motor-type ramp is done. Accepts multiple devices with per-device targets (`deviceList=devs targets`). Still to design: where the ramp loop runs (this process or DPM), **JWT expiry during a long ramp**, what happens to a half-finished ramp if the client disconnects, and restart of this service mid-ramp. |
| `digital_control(_list)`, `off` (+ `_list`) | **PORT, one mutation** | All send a *command string* to the basic-control property. The `_list` variants only differ in efficiency; `individual_commands` sends a different command per device. `/check_status` on `on`/`off` = "only if not already in that state". |
| `on`, `reset`, `positive`, `negative`, `polarity`, `ramp_mode`, `toggle`, `turn` (+ `_list`) | **SKIP** (D23) | ACNET-structure field access; DRF + JSON object covers them. |
| `check_status` | **SKIP** (D13) | Client compares decoded attributes from a normal `.STATUS` read. |
| `compare` | **SKIP** | Client reads two `@oneOf` sources and diffs. (Remaining tolerance/mask/bit-field options are comparison logic, not domain knowledge.) |
| `read_field`, `set_field` | **SKIP** (D23) | Byte `offset`/`length` slice of a property; DRF `{offset:length}` notation covers it, and the JSON-object value union removes the need for field-level access. |
| `fill` | **SKIP** | Builds an array of one repeated value; client does it, then `setDevice`. |
| `copy` | **SKIP** | Read source (possibly with a `@oneOf` source such as `sr`) then set destination(s). Client composition. |
| `alarm_limit(_list)` | **SKIP (D12)** | Read/set `.min/.max` or `.nominal/.tolerance` via DRF fields. Alarm *blocks* are array elements (`G:CHVHEL[3:5]`). The `limit_type` (min/max vs nominal/tolerance) decides which fields apply; the client should read `.limit_type` first. Its alarm-list selectors (`alarm_list=`, `user_alarm_list=`) are `DeviceFilter` terms, not read/set features. |
| `read_struct`, `set_struct` | **SKIP** (D23) | Was PORT-DB (named structure definitions from the database, `structure_info`/`genericStructInfo`). Dropped: the value-union PR replaces ACNET structures with a JSON object, and DRF syntax reaches the fields, so no structure-definition API is needed. |
| `request_device` | **MERGE** | Same as `cancel_request`. |
| `set_list` | **PORT (small)** | Sets many devices in one call, each with its own values (or `same_values`). The only domain feature is *batching*: one DPM `ApplySettings` call with N settings instead of N mutations. [`dpm::set_device`](../../src/g_rpc/dpm.rs) already builds a `SettingList` but only ever puts one entry in it. Proposal: `setDevices(settings: [{drf, value}])` returning per-device status. |
| `increment`, `decrement` | **PORT, BLOCKED on DPM** (D17) | Same as `delta_set` above: signed delta with optional clamp, reported by DPM. |
| `activate`, `deactivate` | **SKIP** (D23) | ACNET-structure field access (frig/GFSDA state machines); DRF covers them. |
| `status_list` | **SKIP** (D13, D23) | Decoded attributes from a normal `.STATUS` read; structure fields via DRF. |
| `nominal_mask` | **SKIP** (D12, D23) | Set side is a DRF alarm field (`.nom`/`.mask`); read side is a normal read. |
| `enable`, `disable` | **SPLIT** | The command is overloaded; the pieces go to different places (see below). |
| `bypass` (+ `/snooze=`, `/abort`) | **MERGE → `/alarms` (exists)** | [`alarms.rs`](../../src/graphql/alarms.rs) already has `bypassAlarms`, `activateAlarms` (unbypass), `snoozeAlarms`, `acknowledgeAlarms` (all take `devices` + `updatedBy`). Remaining gaps: snooze with a *duration or date* argument (**D25**: support it; alarms service will eventually expose it), `/abort`-only bypass, and `enable/unsnooze`. |
| `trigger` | **BLOCKED (D27)** | Fire a clock event (TCLK default, MIBS/RRBS/TVBS beam-sync variants). Nothing exists: [`clock.rs`](../../src/g_rpc/clock.rs) only has `subscribe`, and `/tlg` only has `getVersion`, `diagnosticsInline`, `placementInline`. In scope for later — the clock system is being updated; wait for its proto. |
| `cancel_request`, `request_device` | **MERGE** | Subscription lifecycle. |
| `change_device` (G:CDVn aliases), `acl_option` | **SKIP-LANG** | |

**`enable` / `disable` / `bypass` decomposition:**

| Target of the command | Where it goes |
| --------------------- | ------------- |
| Device enable/disable/activate/deactivate (frig FSMs, loops, step motors) | `digitalControl` with command text `enable`/`disable`/`activate`/`deactivate` (the `set` help lists these as control strings). |
| Analog/digital **alarm** enable, disable, bypass, snooze | **MERGE → `/alarms`** (existing mutations; see `bypass` above). Per-alarm *flags* (abort enable/inhibit, display on/off) have `set` control strings (`enable_abort`, `abort_inhibit`, `enable_display`, `disable_display`) that `digitalControl` can pass through (D11). |
| Alarm *logging* flags, `alarm_used` / `never used` flags | **DROP** (D26). |
| **Clock event** enable/disable (`enable/clock=mibs 7B`) | **BLOCKED** (D27): no existing API (see `trigger`). Same future clock service. |
| `stale_errors`, `exit_on_error`, `embedded_errors`, `library_errors`, `timestamp_caching`, `obsolete_devices`, `dbnews` | **SKIP-LANG**: ACL runtime switches. |

**Proposed GraphQL shape (for discussion, nothing built):**

```graphql
# /acsys
extend type Mutation {
  # Replaces digital_control, on/off/reset/positive/negative/polarity/ramp_mode/toggle/turn and *_list.
  digitalControl(commands: [DigitalControlRequest!]!, onlyIfNeeded: Boolean = false): [DigitalControlResult!]!
  # Replaces delta_set / increment / decrement. BLOCKED on DPM (D17).
  deltaSet(requests: [DeltaRequest!]!, minimum: Float, maximum: Float): [DeltaResult!]!
  # Replaces set_list (batch).
  setDevices(settings: [DeviceSetting!]!): [SettingResult!]!
  # Replaces ramp (D19).
  startRamp(request: RampRequest!): RampId!
  cancelRamp(id: RampId!): Boolean!
}
extend type Subscription { rampProgress(id: RampId!): RampProgress! }
input DigitalControlRequest { drf: String!, command: String! }  # DRF + command text, e.g. "on"
```

Both would also accept a `DeviceFilter` variant (D10), most likely as a `@oneOf` input of `explicit | filter`.

**Pilot revision (after D17):** `digitalControl` replaces ~10–20 ACL commands, is DPM-only, and
exercises JWT pass-through. D11 removed its last unknown (DPM maps command text), so it is
**pilot #1**. `setDevices` (batch set) is **pilot #2**: tiny, and it reuses the existing
`dpm::set_device` plumbing. `deltaSet` is **BLOCKED on DPM** (D17), so it is *not* a pilot until DPM
ships the delta setting. `ramp` is not a pilot (long-running, needs design).

## Pass 2 findings: alarms group

**Read:** `alarm_clear`, `alarm_info`, `alarm_message`, `alarm_status`, `bypassed_alarms`,
`abort_alarm_log`, `alarm_log`, `alarm_edp_log` (confirmed same shape as `alarm_log`:
start/end/interval, device, text, node, priority, type, alarm_list, analog/digital, state,
bad/good, count_only, max_entries, max_count).

Existing `/alarms` surface (from [`alarms.rs`](../../src/graphql/alarms.rs)): mutations
`acknowledgeAlarms`, `activateAlarms`, `bypassAlarms`, `snoozeAlarms`, `createAlarmTimer`,
`deleteAlarmTimer`, `updateAlarmTimer`; queries `alarmsGroupMetadata`, `alarmsGroups`,
`alarmsUserLayouts`, `alarmsSnapshot`, `alarmsTimers`; subscription `alarms` (streams the alarms
topic).

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| `alarm_status` (read analog/digital alarm status for a device list) | **SKIP** | It is a normal `.STATUS` read (D13) over a device list (D2/D10). No new API. |
| `alarm_info` (current alarms, bypassed/snoozed/enabled/never-used/suppressed, filtered by device/node/alarm_list/alarm_group/analog/digital) | **MERGE → `/alarms`** | `alarmsSnapshot` + the `alarms` subscription already cover "current alarms". The *filters* (`device`, `node`, `alarm_list`, `alarm_group`, `analog`/`digital`, `never_used`, `suppressed`) are the gap: add them as arguments to `alarmsSnapshot`/`alarms` once the alarms service supports them. `never_used`/`suppressed` overlap D26 (dropped) — confirm. |
| `bypassed_alarms` (time-ranged, filterable bypass history) | **PORT-DB** | A *history* query over the alarms DB (start/end, device, property, console, program, node, user, setting type, …). No existing API. Needs an alarms-service history query. |
| `alarm_clear` (force front-end alarm repost, per node or all) | **PORT, privileged** | Sends a request to clear/repost front-end alarms. Privileged (owner: Brian Hendricks). No existing API. Candidate for `/alarms` once the alarms service exposes it. |
| `alarm_message` (post or clear an alarm message) | **PORT, privileged** | Posts/clears an alarm message on a device. Privileged. No existing API. Candidate for `/alarms`. |
| `abort_alarm_log`, `alarm_log`, `alarm_edp_log` (time-ranged alarm history) | **PORT-DB** | Uniform shape: start/end/interval, device, text, node, priority, type, state, analog/digital, max_count. One generic paginated alarm-history query on `/alarms` covers all three (the `type` argument selects abort vs. normal vs. EDP). Needs an alarms-service history query. |
| `bypass` / `enable` / `disable` (alarm side) | **MERGE → `/alarms` (exists)** | Already covered by `bypassAlarms`/`activateAlarms`/`snoozeAlarms`. Snooze duration/date gap → D25. |

**Net:** the alarms group needs (1) filter arguments on the existing snapshot/subscription,
(2) one generic paginated **alarm-history** query (PORT-DB), and (3) two privileged mutations
(`alarmClear`, `alarmMessage`). All three are alarms-service dependencies, not this resolver's.

## Pass 2 findings: data stores (history) group

**Read:** `logger_get`, `logger_get_array`, `restore`, `save`, `sr_dir`, `saverestore_get`,
`save_set`, `dbset`, `update_db_setting`, `download`, `fe_download_list`, `setting_history`,
`setting_log`, `sr_set`.

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| `logger_get` / `logger_get_array` (time-ranged data-logger reads) | **MERGE → `/acsys`** | This is the `logger{start,end[,node,accuracy]}` data source of D22. The existing `archivedData`/`epicsArchivedData` subscriptions already stream logger data. The *query* form (start/end/interval, min_delta, num_skip, skip_duplicates, node, list, max_entries, first/last, sum/min/max/integral/derivative) is the gap: a paginated `loggerData` query on `/acsys` backed by DPM's logger source. The value transforms (absolute_value, truncate_*, cut_min/max, bit_number/mask, on_off/ready_tripped/…) are client-side. |
| `restore` (restore a setting from db / sr / dl / memory) | **MERGE → `/acsys`** | It is a *set* whose value comes from a data source. With D22's `@oneOf` source (`live`/`saveRestore`/`logger`), `restore` = `setDevices` with a source argument. `db` and `memory` sources are deferred (D22). Privileged. |
| `save` (save devices into a save/restore file) | **PORT-DB, privileged** | Creates a save file (file number, title, operator protection, device list). No existing API. Needs a save/restore service. |
| `sr_dir` (save/restore file directory) | **PORT-DB** | Lists save files by system/date/title, and which devices are in a file. No existing API. Needs a save/restore service. |
| `saverestore_get` (read values across save/restore files) | **MERGE → `/acsys`** | A *read* with the `saveRestore` source of D22, plus a file-range/system filter. Backed by DPM's `saveRestore` source. |
| `sr_set` (set the value for a device in a save file) | **PORT-DB, privileged** | Sets values in save/restore files only. Supports file_number, error_status, values_per_device, allow_inserts, scaled/raw, length/atomic_size/maximum_size, num_elements/num_values/all, offset/index/array_index, alarm fields (minimum/maximum/nominal/mask/tries), file, family. Needs a save/restore service. |
| `save_set` (named save/compare/restore set of device settings) | **PORT-DB, privileged** | Create/append/overwrite/delete/get/compare/restore a named set. Needs a save/restore service. |
| `dbset` (set the database setting record) | **PORT-DB, privileged** | Writes the *database* setting record (not the live device). Needs a devdb write service. |
| `update_db_setting` (make the DB record equal the current setting) | **PORT-DB, privileged** | Same as `dbset` but reads the current value first. Needs a devdb write service. |
| `download` (download the most recent DB setting to the device) | **PORT-DB, privileged** | Pushes the DB setting record to the front end. Supports family, props (all/alarms/specific), init, node, location. Needs a devdb/front-end service. |
| `fe_download_list` (read/modify front-end download lists) | **PORT-DB, privileged** | Read/add/delete/move entries in a node's download list. Needs a devdb/front-end service. |
| `setting_history` (history of setting values for a device) | **PORT-DB** | Time-ranged setting-value history. Needs a setting-history service. |
| `setting_log` (setting log entries) | **PORT-DB** | Time-ranged setting log, filterable by device/property/console/program/node/user/… Needs a setting-log service. |

**Net:** the data-stores group splits into (1) **DPM-backed** reads/sets that reuse the D22
`@oneOf` source (`logger_get`, `restore`, `saverestore_get`) — these are `/acsys` work, not new
services; and (2) a large **PORT-DB, mostly privileged** cluster (save/restore files, DB setting
records, download lists, setting history/log) that needs save/restore and devdb-write services.
The privileged mutations are high blast radius; do them last and behind the forwarded JWT (D3).

## Pass 2 findings: clock / timeline / machine group

**Read:** `event_info`, `tlg_control`, `tlg_info`, `tlg_load`, `blm_data`, `blm_frame_data`,
`beam_switch`, `booster_turns`, `mdat_info`, `clock_history_source`, `user_event`, `bpm_data`,
`bpm_frame_data`, `bpm_tbt_trigger`, `lattice_data`. **Not read yet:** `trigger` (already covered by D27).

`bpm_data`/`bpm_frame_data` read machine/detector/frame-type/frame-number/num-frames and return
positions/intensities + status + timestamps — same shape as the BLM reads, so the `/blm` merge
check applies. `bpm_tbt_trigger` is a *set* (enable/disable, global delay, events) → privileged,
PORT-LATER. `lattice_data` reads machine/lattice/element-type lattice data → read-only PORT-DB.

Existing surface: `/tlg` has `getVersion`, `diagnosticsInline`, `placementInline`;
[`clock.rs`](../../src/g_rpc/clock.rs) only has `subscribe`; `/blm` exists.

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| `event_info` (clock event name/description/times, by event or name/description search) | **PORT-DB** | Clock-event metadata + last-occurrence times. Needs a clock/TLG service. Overlaps the `eventInfo`/`clockEventDescription` intrinsic functions. |
| `tlg_info` (TLG-generated events, reset info, event times, cycle lengths, supercycle length, sanity check) | **PORT-DB** | Read-only TLG state. Needs a TLG service. |
| `tlg_control` (enable/disable study & MBooNE auto-events, rates, minimums) | **PORT-DB, privileged** | Mutates TLG parameters. Needs a TLG service. |
| `tlg_load` (load a new timeline) | **PORT-DB, privileged** | Loads a timeline file. Needs a TLG service. |
| `trigger` (fire a clock event) | **BLOCKED** (D27) | Clock system being updated; wait for its proto. |
| `blm_data` / `blm_frame_data` (BLM loss by machine/detector/frame) | **MERGE → `/blm`** | `/blm` already exists. Check whether its fields cover machine/frame-type/frame-number/num-frames and the loss/status/timestamp/location outputs; add arguments if not. |
| `bpm_data` / `bpm_frame_data` / `bpm_tbt_trigger` (BPM position/intensity) | **MERGE → `/blm`** (likely) | Same shape as BLM. Confirm `/blm` covers BPM before adding anything. |
| `beam_switch` (read/set a software beam switch) | **PORT-DB, privileged** | Console-environment-only in ACL; set requires a console. Needs a service that owns beam switches. |
| `booster_turns` (read/set Booster turns for a reset event) | **PORT-DB, privileged** | Needs a clock/TLG service. |
| `mdat_info` (MDAT frame name/description/values) | **PORT-DB** | MDAT frame metadata. Needs a clock/TLG or MDAT service. |
| `clock_history_source` (read/set the clock event history source) | **PORT-DB** | Sets the source for clock event history information (live/recent info, save file, log file, TLG). Needs a clock/TLG service. |
| `user_event` (create, assert, get, or delete a user event) | **PORT-DB, privileged** | User events allow marking a software occurrence with a timestamp and optional value. Create/get/get_info/directory/assert/delete operations. Needs a clock/TLG service. |
| `lattice_data` (retrieves accelerator lattice data) | **PORT-DB** | Accelerator lattice data. Needs a lattice service. |

**Net:** the clock/TLG group is almost entirely **PORT-DB** and mostly **privileged**, and it is
gated by D27 (the clock system is being updated). The BLM/BPM reads are the only likely merges
into an existing endpoint (`/blm`). Defer this whole group until the clock update lands.

## Pass 2 findings: database / metadata group

**Read:** `show`, `list`, `node_info`, `error_text`, `node`, `node_list`, `oos_info`, `structure_info`, `phone_dir`, `user_info`, `console_info`, `switch_info`, `program_info`, `database_info`.

Existing surface: `/devdb` (device database, read-only), `/unr` (node/device registry).

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| `show` (device database info: name, text, node, property, alarm block, dbset, audit, save info, bitnames, …) | **PORT-DB → `/devdb`** | This is the big one: ~60 selectable parameters per device. Maps to a `/devdb` `device(name:)` type with selectable fields (the "Device oriented" intrinsic group). The `device_query=`/`node=`/`name=` selectors are `DeviceFilter` terms (D20). Historic (`date=`) and logger variants are extra arguments. |
| `list` (formatted listing of device parameters; device selection by tag=value) | **SKIP (report) + PORT-DB (selection)** | The *format string* is report formatting → not ported. The *device selection* (`devices=`, `device_query=`, `node=`, `trunk=`, `name=`, `dbquery=`) is `DeviceFilter` (D20) → `/devdb` `devices(filter:)`. |
| `node_info` (node description, keeper, type, special devices, characteristics, search) | **PORT-DB → `/devdb`** (D9) | Node metadata + node search. Maps to a `/devdb` `node(name:)` type with selectable fields and a `nodes(filter:)` search. Overlaps `/unr` — check before adding. |
| `error_text` (ACNET error text by code/name/text/facility) | **PORT-DB** | Small, pure lookup. Maps to a `/devdb` (or new) `errorText(code:)` / `errors(filter:)`. Good first test of the gRPC-proposal process, but blocks on the DB service. |
| `node` (operations on an ACNET node: ping, uptime, download, tasks, versions, time, alarm info, etc.) | **PORT-LATER, privileged** | Node control operations (ping, reboot, download, tasks, versions, time, alarm info, download lists, etc.). Overlaps `/unr`. Privileged; do later. |
| `node_list` (list node parameters with format string) | **SKIP (report) + PORT-DB (selection)** | Same split as `list`: format string not ported; node selection → `nodes(filter:)`. Node list specifiers include name, keeper, backup, description, location, system, hardware, software, status, area, opsys, ip_name, is_fe, is_oac, is_console, is_central, supports_alarms, supports_ftp, supports_tclk, supports_gets32, alarm_list, download_list, trunk, node, node_type, characteristic, send_tables. |
| `oos_info` (out of service / broken device information) | **PORT-DB** | Time-ranged OOS/broken device table with device, comment, user, process filters. Needs a devdb service. |
| `structure_info` (generic structure information) | **SKIP** (D23) | Structure definitions dropped by D23; clients decode JSON objects themselves. |
| `phone_dir` (accelerator phone book lookup) | **PORT-DB** | Phone book lookup by name, user_name, last_name, first_name, extension. Needs a user/contact service. |
| `user_info` (console user or console node information) | **PORT-DB** | User information: full name, status, extension, ID, permissions, console classes, subscriptions, maintainer devices, etc. Needs a user service. |
| `console_info` (console information) | **PORT-DB** | Console information: user, location, server, phone, class, program, pool status, config, setting locks, clock type, DPM info, window titles, etc. Needs a console service. |
| `switch_info` (network switch information) | **PORT-DB** | Network switch metadata: description, location, keeper, backup, attached nodes, status, area, IP name. Needs a network service. |
| `program_info` (program information) | **PORT-DB** | Program metadata: description, author, keeper, backup, last modified, index pages, SAs, help, stats, affiliations, subscribers, usage, etc. Needs a program service. |
| `database_info` (database monitoring information) | **PORT-DB** | Database connection monitoring: user, client, node, command, status, database name, pid. Needs a DB monitoring service. |

**Net:** the metadata group is the home of the **`DeviceFilter`** (D20) and the `/devdb`
`device`/`node` selectable-field types. `show` and `node_info` are the two big PORT-DB items;
`error_text` is the smallest. All need the devdb gRPC service. The report-formatting half of
`list`/`node_list` is not ported. Additional metadata services needed: user, console, network,
program, DB monitoring.

## Pass 2 findings: audit / history logs group

**Read:** `error_log`, `audit_log`, `beam_permit_log`, `console_log`, `cpld_log`, `downtime_log`, `event_log`, `node_audit_log`, `program_log`, `state_log`.

Every log command has the same shape: `start`/`end`/`interval`, a device/node/program filter,
`count_only`, `max_entries`, `max_count`, and a pile of `show_*` field selectors. The `show_*`
selectors are report formatting → not ported; the *fields* come back in the GraphQL type.

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| All `*_log` commands (time-ranged history queries) | **PORT-DB** | One **generic paginated log query** design, then one field per log. Each log has its own filter terms and row fields, but the pagination/time-range/count skeleton is shared. Needs a DB-access log service. |
| `error_log` (ACNET error history) | **PORT-DB** | Representative example: start/end/interval, error/facility, device/property, program/node, error_class/set, crate/slot/channel, max_count. |
| `audit_log` (device edit history) | **PORT-DB** | Device edit history: start/end/interval, device, property, field, previous_value, user_name, device_node, count_only, max_entries. |
| `beam_permit_log` (beam permit log entries) | **PORT-DB** | Beam permit log: start/end/interval, system, module, message, permit_status, sort_type, count_only, max_entries. |
| `console_log` (console log entries) | **PORT-DB** | Console log: start/end/interval, console, slot, search, count_only, max_entries, last, asc/desc. |
| `cpld_log` (CPLD program log entries) | **PORT-DB** | CPLD program log: start/end/interval, program, index_page, user, console, slot, duration, normal_exit, user_abort, program_crash, count_only, max_entries, sort. |
| `downtime_log` (downtime log entries) | **PORT-DB** | Downtime log: start/end/interval, text, machine, system, entry_type, minimum_length, highlight_length, allow_pending, display_total, order_by_length/machine/machine_system, count_only, max_entries, max_time, list_machines/systems. |
| `event_log` (clock event history) | **PORT-DB** | Clock event history: start/end/interval, event, tclk/pclk/nml, time, cond (all/equal/not_equal/less_than/less_equal/greater_than/greater_equal), count_only, max_entries, last. |
| `node_audit_log` (node edit history) | **PORT-DB** | Node edit history: start/end/interval, node, user_name, field, previous_value, operation, ip_name, trunk, keeper, backup, system, area, software, hardware, opsys, node_status, is_console, is_central, is_frontend, is_oac, asc/desc, count_only, max_entries. |
| `program_log` (program shared log entries) | **PORT-DB** | Program shared log: start/end/interval, text, author, count_only, max_entries, last, asc/desc, sort, stats, list_names. |
| `state_log` (state event history) | **PORT-DB** | State event history: start/end/interval, state device, count_only, max_entries. |

**Net:** design **one** generic paginated log type (`LogQuery` input with time range + filter +
pagination; `LogEntry` output) and add one `/devdb` (or new) field per log. This is a single
clustered gRPC ask to the DB team, not N small ones.

## Pass 2 findings: node / process control group

**Read:** `ping`, `acnet_request`, `check`, `reboot`, `restart`, `clear`, `pid_loop`, `exec_seq_file`, `run_dabbel`. `wait` → SKIP-LANG.

| ACL feature | Verdict | Notes |
| ----------- | ------- | ----- |
| `ping` (normal or ACNET ping a node) | **PORT-LATER, privileged** | Returns is_up + response times. Needs a node service. |
| `reboot` (hard/soft reboot a node) | **PORT-LATER, privileged** | High blast radius. Needs a node service + auth design. Supports hard (reboot device) and soft (ACNET message) reboots. |
| `restart` (restart a node, console, or process) | **PORT-LATER, privileged** | High blast radius. Needs a node service + auth design. Can restart nodes, consoles, utility windows, alarm displays, alarm daemons. |
| `clear` (clear/reset an ACL resource) | **SKIP-LANG** | Clears ACL error parameters; not a domain feature. |
| `check` (is a control-system service ready) | **PORT-LATER** | Readiness probe for clock events, state events, nodes. Returns true/false. |
| `acnet_request` (send an ACNET request to a node/process) | **PORT-LATER, privileged** | Low-level request/reply with typed request/reply buffers. Needs a node service. |
| `pid_loop` (launch a PID loop to control a parameter) | **PORT-LATER, privileged** | Specialist control loop with monitor/set devices, PID parameters, setpoint, loop time. Needs a control service. |
| `exec_seq_file` (execute a Sequencer file) | **PORT-LATER, privileged** | Executes Sequencer files (PA1028) for efficient device setting/comparison. Needs a Sequencer service. |
| `run_dabbel` (execute DABBEL commands) | **SKIP-NO** | Device-DB edit syntax; not ported (like the DABBEL intrinsic group). |

**Net:** the whole group is **PORT-LATER** and privileged. Defer until the pilots and the
read-only PORT items are done; needs a node-control service and an auth design.

## Phase 2: complexity ranking and pilots

Scoring axes (lower = easier): **data source** (DPM-only = 0, existing gRPC = 1, new DB gRPC = 2,
blocked = 3), **options** (few = 0, many = 2), **new types** (none = 0, some = 1, many = 2),
**mutation risk** (read = 0, low = 1, high/privileged = 2), **streaming** (no = 0, yes = 1).

### Tier 1 — unblocked, DPM-only (do first)

| Rank | Item | Score | Notes |
| ---- | ---- | ----- | ----- |
| 1 | **`digitalControl`** (pilot #1) | 0+1+1+1+0 = 3 | Replaces ~10–20 ACL commands. DPM-only, JWT pass-through. D11 removed the last unknown. |
| 2 | **`setDevices`** (pilot #2) | 0+0+1+1+0 = 2 | Batch set; reuses `dpm::set_device`'s `SettingList`. Deprecate `setDevice` (D21). |
| 3 | `DeviceFilter` expansion on `/acsys` (D10/D20/D24) | 1+1+1+1+0 = 4 | Needs a devdb client (`DEVDB_GRPC_HOST`); `FEATURE_DISABLED` when unset. No cap (D24). |
| 4 | `ramp` → `startRamp`/`cancelRamp`/`rampProgress` (D14/D19) | 1+2+2+2+1 = 8 | Long-running; design cancel + JWT expiry + restart. Not a pilot. |

### Tier 2 — DPM-backed, reuse the D22 `@oneOf` source

| Rank | Item | Score | Notes |
| ---- | ---- | ----- | ----- |
| 5 | `loggerData` query (from `logger_get`) | 1+2+1+0+0 = 4 | Paginated logger read via DPM's `logger` source. |
| 6 | `restore` / `saverestore_get` (set/read from `saveRestore` source) | 1+1+1+1+0 = 4 | `restore` = `setDevices` with a source; `saverestore_get` = read with the source. |
| 7 | `deltaSet` (from `delta_set`/`increment`/`decrement`) | **BLOCKED** (D17) | Needs the DPM delta-setting TO-DO. Not a pilot until DPM ships it. |

### Tier 3 — read-only PORT-DB (cluster into gRPC asks)

| Rank | Item | Score | Notes |
| ---- | ---- | ----- | ----- |
| 8 | `error_text` → `errorText`/`errors(filter:)` | 2+0+1+0+0 = 3 | Smallest DB item; good first gRPC-proposal test. |
| 9 | `show` → `/devdb` `device(name:)` selectable fields | 2+2+2+0+0 = 6 | ~60 parameters; the big device-metadata type. |
| 10 | `node_info` → `/devdb` `node(name:)` + `nodes(filter:)` | 2+2+2+0+0 = 6 | Node metadata + search (D9). Check `/unr` overlap. |
| 11 | `list`/`node_list` device/node *selection* → `devices`/`nodes(filter:)` | 2+1+1+0+0 = 4 | Format string not ported; selection is `DeviceFilter`/`NodeFilter`. |
| 12 | `*_log` → one generic paginated log query | 2+1+1+0+0 = 4 | One design, one field per log. |
| 13 | Alarm filters on `alarmsSnapshot`/`alarms` + alarm-history query | 2+1+1+0+0 = 4 | Alarms-service dependency. |

### Tier 4 — privileged / PORT-LATER (do last)

Save/restore files (`save`, `sr_dir`, `sr_set`, `save_set`), DB setting records (`dbset`,
`update_db_setting`, `download`, `fe_download_list`), setting history/log, clock/TLG
(`event_info`, `tlg_*`, `booster_turns`, `mdat_info`; `trigger` BLOCKED by D27), beam switch,
node/process control (`ping`, `reboot`, `restart`, `clear`, `check`, `acnet_request`). All need
new services and/or an auth design; high blast radius.

### Pilots confirmed

**#1 `digitalControl`**, **#2 `setDevices`**. Both Tier 1, DPM-only, unblocked. `deltaSet` is
blocked on DPM (D17); `ramp` needs design. Everything else is Tier 2+ and waits on DPM sources or
DB gRPC services.

## Open questions

(Answered and moved to decisions: former Q1 → D16 + D22, Q2 → D20, Q3 → D24, Q4 → D17, Q5 → D19, Q6 → D18, Q7 → D25, Q8 → D26, Q9 → D21, Q10 → D27.)

**None outstanding.** All ten questions have been answered.

## Pass 2 completion summary

**All PORT command help texts have been read and recorded.** The following domain groups are complete:

1. **Device read/set group** — Complete (closed by D23 for ACNET-structure field access)
2. **Alarms group** — Complete: `alarm_clear`, `alarm_info`, `alarm_message`, `alarm_status`, `bypassed_alarms`, `abort_alarm_log`, `alarm_log`, `alarm_edp_log`
3. **Data stores (history) group** — Complete: `logger_get`, `logger_get_array`, `restore`, `save`, `sr_dir`, `saverestore_get`, `save_set`, `dbset`, `update_db_setting`, `download`, `fe_download_list`, `setting_history`, `setting_log`, `sr_set`
4. **Clock / timeline / machine group** — Complete: `event_info`, `tlg_control`, `tlg_info`, `tlg_load`, `blm_data`, `blm_frame_data`, `beam_switch`, `booster_turns`, `mdat_info`, `clock_history_source`, `user_event`, `bpm_data`, `bpm_frame_data`, `bpm_tbt_trigger`, `lattice_data` (except `trigger` which is BLOCKED by D27)
5. **Database / metadata group** — Complete: `show`, `list`, `node_info`, `error_text`, `node`, `node_list`, `oos_info`, `structure_info`, `phone_dir`, `user_info`, `console_info`, `switch_info`, `program_info`, `database_info`
6. **Audit / history logs group** — Complete: `error_log`, `audit_log`, `beam_permit_log`, `console_log`, `cpld_log`, `downtime_log`, `event_log`, `node_audit_log`, `program_log`, `state_log`
7. **Node / process control group** — Complete: `ping`, `acnet_request`, `check`, `reboot`, `restart`, `clear`, `pid_loop`, `exec_seq_file`, `run_dabbel`

**Key findings:**
- Most commands are **PORT-DB** requiring new gRPC services (devdb, alarms, save/restore, clock/TLG, node control, user, console, network, program, DB monitoring)
- The **DeviceFilter** (D20) is the central abstraction for device/node selection across all commands
- Report formatting (`show_*` selectors, format strings) is **not ported**; data comes back in GraphQL types
- Privileged mutations (save/restore, DB writes, node control) are **PORT-LATER** and need auth design
- The clock/TLG group is **gated by D27** (clock system being updated)
- Pilots confirmed: **#1 `digitalControl`**, **#2 `setDevices`** (both Tier 1, DPM-only, unblocked)

**Next:** Phase 2 ranking is complete. Ready to proceed to Phase 3 (pilot implementation) or Phase 4 (main loop) as appropriate.
