# Changelog

All notable changes to this project will be documented in this file.

This changelog follows the [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format.

## [0.9.0] - 2026-12-22

### Added

- Added unauthenticated HTTPS endpoints for Kubernetes probes: `/healthz` checks that the gateway can respond without contacting upstreams, and `/readyz` reports whether the selected readiness policy passes. Upstream checks run in the background; probe requests read cached results.
- Added `READINESS_POLICY`: `local-only` (default) checks gateway initialization, `any-upstream` requires one eligible backend, and `all-required` requires every entry in `REQUIRED_UPSTREAMS`. `REQUIRED_UPSTREAMS` is still validated at startup under all three policies.
- Added `dpm`, `faas`, and `epics_archive` to `REQUIRED_UPSTREAMS`. They use built-in endpoints and need no additional environment variables. DPM needs one healthy pool member; FaaS checks its read-only systems endpoint; EPICS checks the retrieval app's `/ping` without requesting device data.
- Readiness checks reuse gRPC connections. If a health RPC is unimplemented or denied, the check verifies reachability only.
- Added this CHANGELOG.
