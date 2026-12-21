# Design note: `setDevices` (pilot #2)

**ACL commands replaced:** `set_list` (batch set). Also the home for deprecating `setDevice`
(D21) and, later, `DeviceFilter`-driven sets (D10).

## Operation kind

**Mutation.**

## Placement

`/acsys`, on the existing `ACSysMutations` type. `setDevice` is marked
`#[graphql(deprecation = "Use setDevices")]` and keeps working until clients migrate (D21).

## ACL options kept / dropped

| ACL option | Disposition |
| ---------- | ----------- |
| batch (many devices, one call) | **Kept** — the whole point. One DPM `Set` call with N settings. |
| per-device values vs `same_values` | **Kept** as per-entry `{drf, value}`; `same_values` is client sugar. |
| array index / offset / length | **Dropped** — DRF covers it (D1/D23). |
| alarm qualifiers (`minimum`, `maximum`, …) | **Dropped** — DRF field set through `setDevices` (D12). |
| `/no_set` (dry-run) | **Dropped** (D18). |
| `/output`, `/no_cc`, `/verbose`, `x={variable}` | **Dropped.** |

## Data sources

DPM only. [`dpm::set_device`](../../../src/g_rpc/dpm.rs) already builds a `SettingList` but only
ever puts one entry in it; we add a batch helper that puts N.

## Return type

`[SettingResult!]!` — one entry per setting, in order:

```graphql
input DeviceSetting {
  drf: String!
  value: DevValue!
}

type SettingResult {
  drf: String!
  status: StatusReply!
}
```

## Errors / auth

- Forwards the caller's JWT (D3) via the existing bearer-token metadata path.
- Per-device status is returned rather than failing the whole batch, so a client can see which
  devices were rejected.

## Test plan

- Unit test: N settings → N `Setting` entries, order preserved, values converted via the existing
  `From<DevValue> for device::Value`.
- Unit test: empty list rejected.
- Integration-style test with a mocked DPM `Set` reply once wired.

## Open items

- `DeviceFilter` variant (D10/D24) — follow-up; no cap on expansion (D24), per-device results
  required.