# Changelog

All notable changes to ShapeFlux will be documented in this file.

The format is based on Keep a Changelog, and this project follows Semantic Versioning.

## [0.1.0] - 2026-03-14

### Added

- First public ShapeFlux release with a complete Rust workspace layout.
- Core sync engine with shape-scoped snapshot/delta delivery and deterministic diffing.
- Durable event log abstraction with JSONL and SQLite backends.
- WebSocket sync server with:
  - health/readiness endpoints
  - metrics and trace endpoints
  - checkpoint persistence and replay-based resume
  - optional control-plane endpoints
- Access-control model with registered shapes and principal policies.
- PostgreSQL CDC and logical-replication integration path.
- `sflux` launcher binary and npm package (`@shapeflux/sflux`).
- Multi-language README set (`EN`, `zh-CN`, `ja`, `es`) and i18n translation scaffold.

### Quality

- Workspace formatting, clippy, and full test suite passing locally.

