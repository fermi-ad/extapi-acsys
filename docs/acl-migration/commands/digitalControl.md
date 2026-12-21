# Design note: `digitalControl` (pilot #1)

> **⚠ Possibly redundant (D28).** `setDevices` can accomplish the same thing, because DPM already
> knows how to translate the command-string argument to the digital-control command. Keep this
> mutation for now; **revisit after the ACL migration is complete** as part of the post-migration
> review of redundant commands. Its extra arguments (e.g. `onlyIfNeeded`/`/check_status`) may give
> it enough flexibility to keep — decision deferred.

**ACL commands replaced:** `digital_control`, `digital_control_list`, and the plain control
strings of `set` (`enable`, `disable`, `enable_alarm`, `bypass_alarm`, `enable_abort`,
`abort_inhibit`, `enable_display`, `disable_display`, `dc`, `ramp`). The ACNET-structure field
access (`on`/`off`/`reset`/`positive`/`negative`/`polarity`/`ramp_mode`/`toggle`/`turn`/
`activate`/`deactivate`) is **not** here — D23 routes those through DRF + the JSON-object value
union.

## Operation kind

**Mutation.** It changes device state.

## Placement

`/acsys`, on the existing `ACSysMutations` type. New input/output types live in
[`src/graphql/acsys/types.rs`](../../../src/graphql/acsys/types.rs).

## ACL options kept / dropped

| ACL option | Disposition |
| ---------- | ----------- |
| device list / `/family` / `/whole` | **Dropped for v1.** Explicit DRF list only. `DeviceFilter` expansion (D10/D20/D24) is a follow-up; the input is shaped so a filter variant can be added without breaking clients. |
| `/check_status` ("only if not already in that state") | **Dropped for v1.** Needs a read-then-compare; revisit with `onlyIfNeeded` once the status decode path is settled. |
| `/output`, `/no_cc`, `/verbose`, `/return_error`, `x={variable}` | **Dropped.** Boilerplate; GraphQL returns structured data. |
| `individual_commands` (different command per device) | **Kept** — that is exactly the per-entry `{drf, command}` shape. |
| control command text | **Kept** — passed through to DPM (D11). |

## Data sources

DPM only. The command text is sent as a `device::Value::Text` setting on the DRF; DPM maps the
text to the raw value on the `.CONTROL`/basic-control property (D11). JWT is forwarded (D3).

## Return type

`[DigitalControlResult!]!` — one entry per request, in order:

```graphql
input DigitalControlRequest {
  drf: String!        # e.g. "I:H100.CONTROL"
  command: String!    # e.g. "enable", "dc", "ramp"
}

type DigitalControlResult {
  drf: String!
  status: StatusReply!   # ACNET status (facility_code + status_code * 256)
}
```

## Errors / auth

- Reuses `AuthInfo::token()` and the existing `dpm::set_device` plumbing, which already builds a
  `SettingList` and forwards the bearer token.
- A missing JWT is rejected by DPM (the existing `set_device` warns and blocks); we surface the
  gRPC error as a GraphQL `Error`.

## Test plan

- Unit tests for the request→`SettingList` mapping (N requests → N settings, order preserved).
- Unit test that an empty request list is rejected.
- Integration-style test with a mocked DPM `Set` reply (follow the `*Api` trait pattern used by
  `unr`/`mi8_autotune`) once the resolver is wired; for the pilot, the mapping is pure and tested
  directly.

## Open items

- `DeviceFilter` variant (D10) — follow-up.
- `onlyIfNeeded` (`/check_status`) — follow-up.

## Verification against ACL behavior

Verified against the `digital_control` / `digital_control_list` / `set` help
texts (Phase 2 pass 2, recorded in `COMMANDS.md`), not against a live ACL
session — no ACL installation is available in this environment. Edge cases
confirmed from the help text:

- **Per-device commands** (`individual_commands`): ACL sends a different
  command string per device in one call. Our `{drf, command}` per-entry shape
  reproduces this exactly; order is preserved in the result list.
- **`/check_status`** ("only set if not already in that state"): ACL reads the
  device first and skips the set when already in the target state. Dropped for
  v1 (see above); `onlyIfNeeded` is the follow-up. Note this is a
  read-then-set race in ACL too — our deferred version should document the
  same caveat.
- **Command text passthrough**: ACL passes the control string (e.g. `enable`,
  `dc`, `ramp`) through to the basic-control property; DPM does the mapping
  (D11). No control-scaling lookup happens in this service — confirmed by the
  `set` help text listing these as plain control strings.
- **State-machine strings excluded**: `on`/`off`/`reset`/`positive`/`negative`/
  `polarity`/`ramp_mode`/`toggle`/`turn`/`activate`/`deactivate` are ACNET
  structure field access and are **not** accepted as `command` text here
  (D23); DRF + the JSON-object value union covers them.
- **Empty request list**: rejected with a GraphQL error before any DPM call
  (tested).
- **Partial failure**: DPM returns one ACNET status per setting; a rejected
  device does not fail the batch — the client sees the per-device status
  (matches ACL's per-device status reporting).