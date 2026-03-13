# Contributing To ShapeFlux

Thanks for contributing to ShapeFlux.

## Development Setup

1. Install Rust (edition 2024 compatible toolchain).
2. Clone the repository.
3. Run the quality gates:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

## Commit And Pull Request Guidelines

- Keep changes focused and atomic.
- Include tests for behavior changes where applicable.
- Update docs when command flags, APIs, or runtime behavior changes.
- Use clear commit messages.

## Branching

- Target `main` for normal contributions.
- Keep feature branches rebased on the latest `main`.

## Reporting Issues

When opening an issue, include:

- expected behavior
- actual behavior
- minimal reproduction steps
- environment details (OS, Rust version, command output)

## Security

Please do not post sensitive data in public issues.

