# ShapeFlux MVP Architecture

## Current slice

This repository implements the first end-to-end vertical slice of ShapeFlux, a data-sync kernel:

- authoritative central store
- durable append-only event log abstraction
- partial replication via `ShapeSpec`
- shape registry with server-authoritative definitions
- initial snapshot generation
- incremental delta materialization
- centralized mutation handling with idempotency
- client-scoped access policy evaluation for subscription and mutation requests
- local replica convergence
- CDC-shaped external ingest path
- PostgreSQL logical-replication connection primitives and raw `pgoutput` row decoding
- WebSocket sync server with persistent session checkpoints, HTTP health/status endpoints, opt-in control-plane endpoints, Prometheus metrics export, and lightweight trace export

## Data model

- `Record` - tenant-scoped versioned document
- `RecordChange` - before/after change event stored in the change log
- `ChangeEnvelope` - checkpointed immutable event for replay and persistence
- `ShapeSpec` - partial-replication filter with tenant scope and equality predicates
- `RegisteredShape` - canonical server-owned shape entry used for subscription authorization
- `PrincipalPolicy` - client identity to tenant, shape allow-list, and mutation-table allow-list binding
- `Checkpoint` - monotonic delivery position
- `StoredCheckpoint` - persisted last-acked resume position per client and shape

## Core flow

1. Seed or mutate authoritative records in `SyncEngine`
2. `SyncEngine` appends a `RecordChange` into the in-memory change log
3. `sync-log` persists `ChangeEnvelope` values for replay
4. `pg-cdc` maps external row changes into `RecordChange`
5. `pg-replication` can consume PostgreSQL logical messages, decode raw `pgoutput` rows, and bridge them into `RecordChange`
6. `sync-server` boots from replayed events, optionally tails PostgreSQL replication, resolves client identities against registered shapes and policies, persists replication LSN progress, exposes `healthz/readyz/replication status`, and serves WebSocket clients
7. `ShapeSpec` materializes shape-aware operations from each change
8. `SubscriptionSnapshot` captures current matching records and checkpoint
9. `DeltaBatch` transports incremental operations after a checkpoint
10. `LocalReplica` applies snapshot and delta operations until convergence

## Deliberate MVP boundaries

- no compiled authorization policy yet
- no multi-node fan-out yet
- no distributed session store yet
- no broad mutating control-plane API beyond access-control management yet

## Next implementation steps

1. Add fan-out worker and multi-node coordination
2. Add durable control plane and admin APIs
3. Add multi-worker sharding and failover orchestration
4. Add row/column policy compiler and richer principal claims
