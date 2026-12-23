# `extapi-acsys`

![Latest](../../actions/workflows/cd.yml/badge.svg?branch=main)

Provides public APIs to the Fermilab control system. This service exposes several GraphQL endpoints for various, logical APIs that clients may use to retrieve control system data and, in some cases, make changes to the control system. This service has a [production instance](https://ad-api.fnal.gov/) and a [development instance](https://ad-api-dev.fnal.gov/).

The middle layer of the control system uses gRPCs for communications. The GraphQL resolvers of this service use various gRPC services to obtain the information that is returned. This uses the `async-graphql` and `warp` crates to provide GraphQL over http support. The resolvers use the `tonic` crate for gRPC client support.

## Developers

### Prerequisites

- [Rust >= 1.90](https://www.rust-lang.org/learn/get-started)

#### Kafka (rdkafka) native dependencies

This service uses [`rdkafka`](https://crates.io/crates/rdkafka) (librdkafka bindings) for Kafka pub/sub.

If you are building locally (outside the devcontainer/Docker image), you may need native dependencies installed.

Debian/Ubuntu packages typically required:

- `libsasl2-dev`
- `libcurl4-openssl-dev`

Depending on your environment, you may also need a C toolchain and build tooling (e.g. `cmake`, `pkg-config`). The associated [`dev container`](.devcontainer/devcontainer.json) comes prepackaged with all the development tools necessary to build this project.

### Environment variables

The following variables exist for configuring the service at runtime:

- `ALARMS_KAFKA_HOST` -> Hostname for the Kafka instance that supports the alarms service
- `ALARMS_KAFKA_TOPIC` -> Topic name for alarms in Kafka
- `BLM_GRPC_HOST` -> Hostname for the BLM gRPC service
- `CLOCK_GRPC_HOST` -> Hostname for the clock gRPC service
- `DEVDB_GRPC_HOST` -> Hostname for the DevDB gRPC service
- `GRAPHQL_PORT` -> Port for clients to connect via GraphQL to this service
- `GRPC_ALARMS_DB_HOST` -> Hostname for the Alarms DB Access gRPC service
- `GRPC_ALARMS_SERVICE_HOST` -> Hostname for the Alarms gRPC service
- `PARAMETER_PAGE_GRPC_HOST` -> URL of the parameter page gRPC service
- `MI8_AUTOTUNE_GRPC_HOST` -> Hostname for the MI8 Autotune gRPC service
- `READINESS_POLICY` -> `local-only` (default), `any-upstream`, or `all-required` (see below)
- `REQUIRED_UPSTREAMS` -> Optional comma-separated list of upstreams that must be configured at startup; gates readiness under `all-required`
- `RUST_LOG` -> The default logging environment variable from Rust. Can be configured to log specific crates/modules at different levels from the global default.
- `SCANNER_GRPC_HOST` -> Hostname for the wire scanner gRPC service
- `TLG_GRPC_HOST` -> Hostname for the TLG gRPC service
- `UNR_GRPC_HOST` -> Hostname for the UNR gRPC service

#### Optional upstreams and feature degradation

By default, no upstream variable is required to start the service. If a variable is unset or blank, the service logs a `WARN` naming the variable and the disabled feature, then boots normally. `ALARMS_KAFKA_HOST` and `ALARMS_KAFKA_TOPIC` must both be set to enable alarm subscriptions.

| Variable(s)                                       | Route                                                                                                   | When missing                                                                                         |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `BLM_GRPC_HOST`                                   | `/blm`                                                                                                  | Route is not mounted (404)                                                                           |
| `DEVDB_GRPC_HOST`                                 | `/devdb`                                                                                                | Route is not mounted (404)                                                                           |
| `DEVDB_GRPC_HOST`                                 | `/acsys` plot configuration (`plotConfiguration`, `updatePlotConfiguration`, `deletePlotConfiguration`) | Field returns `FEATURE_DISABLED`                                                                     |
| `MI8_AUTOTUNE_GRPC_HOST`                          | `/mi8-autotune`, `/mi8-autotune/s`                                                                      | Both routes are not mounted (404)                                                                    |
| `TLG_GRPC_HOST`                                   | `/tlg`                                                                                                  | Route is not mounted (404)                                                                           |
| `UNR_GRPC_HOST`                                   | `/unr`                                                                                                  | Route is not mounted (404)                                                                           |
| `SCANNER_GRPC_HOST`                               | `/wscan`                                                                                                | Route is not mounted (404)                                                                           |
| `GRPC_ALARMS_DB_HOST`, `GRPC_ALARMS_SERVICE_HOST` | `/alarms`                                                                                               | Route is not mounted only when both are missing; otherwise affected fields return `FEATURE_DISABLED` |
| `ALARMS_KAFKA_HOST`, `ALARMS_KAFKA_TOPIC`         | `/alarms/s` subscriptions                                                                               | Subscription returns `FEATURE_DISABLED`                                                              |
| `CLOCK_GRPC_HOST`                                 | `/acsys` triggered plots                                                                                | Field returns `FEATURE_DISABLED`                                                                     |

`/acsys`, `/bbm`, `/faas`, and `/parameter-page` are always mounted. The landing page (`/`) only links to mounted routes. Requests that reach a disabled feature inside a mounted route get a GraphQL error with `extensions.code = "FEATURE_DISABLED"`.

#### Requiring upstreams

To keep fail-fast behavior for upstreams a deployment cannot run without, list them in `REQUIRED_UPSTREAMS`:

```shell
REQUIRED_UPSTREAMS=devdb,unr,clock
```

Keys: `alarms_db`, `alarms_kafka` (only with the `kafka` feature), `alarms_svc`, `blm`, `clock`, `devdb`, `dpm`, `epics_archive`, `faas`, `mi8_autotune`, `parameter_page`, `tlg`, `unr`, `wscan`. If any listed upstream is missing its configuration, the service logs every missing variable and exits with a non-zero status. An unknown key is also a startup error, so a typo cannot silently drop a requirement. Unset or blank means nothing is required. `dpm`, `epics_archive`, and `faas` use built-in endpoints and need no environment variables.

### Health probes

`GET /healthz` returns `200` if the HTTPS listener can serve the request, regardless of upstream status. Neither probe requires authentication. `GET /readyz` uses cached checks that run every 10 seconds with a 2-second deadline. When checks are needed, it returns `503` before the policy first passes, when the latest results fail the policy, or when results are at least 30 seconds old.

- **`READINESS_POLICY=local-only` (default):** `/readyz` returns `200` after local initialization without checking upstream availability.
- **`READINESS_POLICY=any-upstream`:** At least one checked upstream (required or optional) must pass, with a few exceptions noted below.
- **`READINESS_POLICY=all-required`:** Every upstream in `REQUIRED_UPSTREAMS` must pass. With an empty list, local initialization is enough.

Notable `any-upstream` exceptions: Clock does not count on its own because it's only exposed indirectly via the triggered plots API, and triggered plots also require DPM to succeed. Kafka counts only when `/alarms` is mounted: at least one alarms gRPC backend must be configured, but it does not need to be healthy for the Kafka subscription to work.

`REQUIRED_UPSTREAMS` is validated at startup under all three policies. An invalid `READINESS_POLICY` also fails startup. The gRPC checks use the standard health service when available; an explicit gRPC `UNIMPLEMENTED`, `UNAUTHENTICATED`, or `PERMISSION_DENIED` status proves reachability, not application health. HTTP-only errors do not count. Kafka checks topic metadata without consuming messages. FaaS checks its read-only systems endpoint. `epics_archive` checks the retrieval app's `/ping` endpoint, not whether data is available for a particular device.

### Parameter pages

`/parameter-page` calls the shared Parameter Page gRPC service. Set `PARAMETER_PAGE_GRPC_HOST` to the in-cluster gRPC URL, for example `http://parameter-page-service:50051`. The GraphQL route stays mounted and returns `FEATURE_DISABLED` when the upstream is missing.

The gateway forwards a caller bearer token when present. For requests without one, it authenticates upstream using the gateway's `SERVICE_TOKEN_FILE`. Configure the service's JWT validator to trust the gateway token and caller tokens.

The gRPC service runs one in-memory replica, so restarting it clears the directory. Configure the gRPC service before switching the gateway to it.

`parameterPages` returns page IDs and titles ordered by title and then ID. `parameterPage(id:)` returns the full page or `null` for an unknown ID.

`createParameterPage` and `updateParameterPage` accept the complete page, including its title and ordered subsystems, tabs, subpages, and entries. A page starts with at least one subsystem, each subsystem has at least one tab, and each tab has at least one subpage. A subpage can have an empty title or no entries. Entry inputs supply one of `comment`, `parameter`, or `mult`. A parameter entry requires a nonblank `drf`. A Mult entry groups zero or more following rows in the same subpage. Mult groups cannot overlap.

Pass the revision from the last read or save as `expectedRevision` on updates and deletes. Stale revisions return `CONFLICT`, missing write targets return `NOT_FOUND`, and page content rejected by a resolver returns `BAD_USER_INPUT`. Schema violations, such as supplying two entry variants in one input object, return GraphQL validation or input coercion errors.

### Error IDs in responses

Alarms and MI8 Autotune requests intentionally return a generic error message that includes an **Error ID** (a UUID). The underlying error details are logged server-side.

To debug an issue reported by a client:

1. Copy the Error ID from the client-visible message.
2. Search the server logs for that UUID to find the corresponding detailed error entry.

### Check out the project:

```shell
$ git clone https://github.com/fermi-ad/extapi-acsys.git
$ cd extapi-acsys
```

The `main` branch is used for deployment; developers cannot commit directly to the `main` branch. Create a development branch which will host your changes. Once you're ready to release them, create a pull request.

### Creating a branch

```shell
$ git checkout -b devel
```

Make changes and commit them to this branch.

### Pushing your branch

```shell
$ git push origin devel
```

Go to GitHub and make a pull request using this branch.
