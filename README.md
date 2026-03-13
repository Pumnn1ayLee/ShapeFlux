# ShapeFlux

ShapeFlux is a Rust synchronization runtime for central-source applications that need selective replication, deterministic deltas, and durable resume semantics.

`ShapeFlux` is the project/product name. Internal crate and binary names (`sync-core`, `sync-server`, `sync-cli`) remain unchanged.

## Languages

[![English](https://img.shields.io/badge/English-README-1f6feb?style=for-the-badge)](./README.md)
[![简体中文](https://img.shields.io/badge/%E7%AE%80%E4%BD%93%E4%B8%AD%E6%96%87-%E8%AF%B4%E6%98%8E-2da44e?style=for-the-badge)](./README.zh-CN.md)
[![日本語](https://img.shields.io/badge/%E6%97%A5%E6%9C%AC%E8%AA%9E-README-d97706?style=for-the-badge)](./README.ja.md)
[![Español](https://img.shields.io/badge/Espa%C3%B1ol-README-b42318?style=for-the-badge)](./README.es.md)

Translation index: `i18n/languages.md`

## Table Of Contents

- [Why ShapeFlux](#why-shapeflux)
- [Core Capabilities](#core-capabilities)
- [Architecture At A Glance](#architecture-at-a-glance)
- [Install](#install)
- [Quick Start](#quick-start)
- [CLI Ergonomics](#cli-ergonomics)
- [HTTP Endpoints](#http-endpoints)
- [Access Control](#access-control)
- [PostgreSQL Replication](#postgresql-replication)
- [Quality Gates](#quality-gates)
- [Performance Baseline](#performance-baseline)
- [Repository Layout](#repository-layout)
- [Current Boundaries](#current-boundaries)
- [Documentation And Translation Workflow](#documentation-and-translation-workflow)
- [Contributing](#contributing)
- [License](#license)

## Why ShapeFlux

ShapeFlux focuses on the practical sync path needed by product teams:

- server-authoritative state
- shape-scoped replication (`ShapeSpec`)
- snapshot + incremental delta delivery
- replayable event history
- checkpointed reconnect/resume
- optional PostgreSQL logical-replication ingest

This gives you CRDT-alternative synchronization where central policy, tenant controls, and operational visibility are first-class.

## Core Capabilities

- Centralized mutation pipeline with idempotency and optimistic concurrency hooks
- Deterministic, shape-aware diffing
- Durable event log abstraction (`jsonl` and `sqlite`)
- WebSocket sync server with status/control HTTP endpoints
- Shape registry and client-scoped access control
- Replication progress persistence (LSN + local checkpoint)
- Prometheus-friendly metrics and bounded trace export

## Architecture At A Glance

1. `sync-core` applies mutations and emits `RecordChange` values.
2. `sync-log` persists `ChangeEnvelope` events for replay.
3. `sync-server` serves snapshots/deltas and persists client checkpoints.
4. Optional `pg-cdc`/`pg-replication` paths ingest external row changes.

See `docs/mvp-architecture.md` for details.

## Install

### Option A: npm launcher (recommended CLI UX)

```bash
npm install -g @shapeflux/sflux
sflux --help
```

Notes:

- Current npm flow builds a native Rust binary at install time.
- If needed, skip postinstall build with `SFLUX_SKIP_BUILD=1`.
- Build later with `cargo build -p sync-server --bin sflux --release`.

### Option B: Cargo aliases (repo-local developer flow)

This repository includes `.cargo/config.toml` aliases:

- `cargo sflux ...` -> run `sync-server` (`sflux` binary, debug profile)
- `cargo sflux-release ...` -> run `sync-server` (`sflux` binary, release profile)
- `cargo sflux-cli ...` -> run `sync-cli`

## Quick Start

Run from repository root.

1. Run end-to-end demos:

```bash
cargo sflux-cli demo
cargo sflux-cli demo-log
cargo sflux-cli demo-cdc
```

2. Start server with demo data:

```bash
sflux --demo --status 127.0.0.1:7001
```

3. Probe health and observability:

```bash
curl http://127.0.0.1:7001/healthz
curl http://127.0.0.1:7001/readyz
curl http://127.0.0.1:7001/metrics
curl http://127.0.0.1:7001/traces
```

If you run through Cargo, use aliases to avoid long `cargo run -p ... --bin ... --` forms:

```bash
cargo sflux --demo --status 127.0.0.1:7001
```

## CLI Ergonomics

Primary flag namespace is `--sflux-*`, with compatibility aliases.

Common short/alias forms:

- `-d` / `--demo`
- `-s` / `--status`
- `-c` / `--control`
- `-t` / `--token`
- `-a` / `--acl`
- `-e` / `--log`
- `-r` / `--replication`
- `--table`

Examples:

```bash
sflux --demo --status 127.0.0.1:7001
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
sflux --replication --table public.issues --status 127.0.0.1:7001
```

## HTTP Endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | Liveness |
| `GET /readyz` | Readiness |
| `GET /replication/status` | Replication worker state |
| `GET /metrics` | Prometheus exposition |
| `GET /traces` | Recent trace events |
| `GET /control/summary` | Runtime summary |
| `GET /control/access-control` | Active access-control snapshot |
| `PUT /control/access-control` | Validate + persist + hot-reload config |
| `GET /control/principals` | Registered principal policies |
| `GET /control/shapes` | Registered canonical shapes |
| `GET /control/checkpoints` | Persisted client resume checkpoints |
| `GET /control/events?from=<checkpoint>&limit=<n>` | Replayable events page |

## Access Control

Run with server-authoritative shapes and principal policies:

```bash
sflux --demo --status 127.0.0.1:7001 --acl ./docs/examples/access-control.json
```

Enable protected control-plane endpoints:

```bash
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
```

When token auth is enabled, `/control/*` accepts either:

- `Authorization: Bearer <secret>`
- `X-ShapeFlux-Control-Token: <secret>`

See `docs/access-control.md`.

## PostgreSQL Replication

Start server with replication worker:

```bash
sflux \
  --replication \
  --ensure-control-plane \
  --table public.issues \
  --progress ./target/replication-progress.json \
  --status 127.0.0.1:7001
```

Operational notes:

- Replication progress stores both LSN and local checkpoint.
- Restart resumes from latest durable replication position.
- Reconnect backoff can be tuned via `--reconnect-base-ms` and `--reconnect-max-ms`.

## Quality Gates

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

## Performance Baseline

Release benchmark command:

```bash
cargo run -p sync-cli --release -- bench --records 50000 --changes 10000 --log-events 1500 --samples 3 --warmup 1
```

This benchmark is intended as a local baseline and regression signal, not a universal production SLO.

## Repository Layout

| Path | Purpose |
| --- | --- |
| `crates/sync-core` | Domain model, shape filtering, mutation and replica logic |
| `crates/sync-log` | Durable event log implementations |
| `crates/pg-cdc` | CDC-shaped change mapper and ingest |
| `crates/pg-replication` | PostgreSQL logical replication decode/bridge |
| `crates/sync-protocol` | Wire protocol types |
| `apps/sync-cli` | Demo and benchmark commands |
| `apps/sync-server` | WebSocket server and status/control APIs |
| `docs/` | Architecture and access-control docs |

## Current Boundaries

Current implementation intentionally does not include:

- multi-node fan-out/distributed session layer
- row/column policy compiler
- broad mutating admin APIs beyond access-control management

## Documentation And Translation Workflow

To keep this README easy to translate and machine-convert:

- English README is canonical source.
- Translations live as sibling markdown files (`README.<locale>.md`).
- Language status is tracked in `i18n/languages.md`.
- Use `i18n/README.template.md` when creating a new translation.

Translation rules:

- Keep section order and heading hierarchy aligned with `README.md`.
- Keep command snippets unchanged.
- Localize explanatory text, not CLI flags or API paths.

## Contributing

Issues and pull requests are welcome.

For substantial changes, open an issue first to align on scope and design.

## License

Dual licensed under `MIT OR Apache-2.0`.

See:

- `LICENSE`
- `LICENSE-MIT`
- `LICENSE-APACHE`
