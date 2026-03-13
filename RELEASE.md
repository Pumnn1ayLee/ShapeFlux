# ShapeFlux Release Guide

This document describes a repeatable release flow for ShapeFlux.

## 1. Verify Quality Gates

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

## 2. Update Versioned Metadata

1. Update workspace version in `Cargo.toml`.
2. Update `package.json` version for npm distribution.
3. Add a new `CHANGELOG.md` entry with date and highlights.

## 3. Create Release Commit And Tag

```bash
git add .
git commit -m "release: ShapeFlux vX.Y.Z"
git tag -a vX.Y.Z -m "ShapeFlux vX.Y.Z"
```

## 4. Push Source And Tag

```bash
git push origin main
git push origin vX.Y.Z
```

## 5. Publish npm CLI (Optional)

```bash
npm publish --access public
```

Package name: `@shapeflux/sflux`

## 6. Publish GitHub Release

1. Open the `vX.Y.Z` tag in GitHub.
2. Create release notes from `CHANGELOG.md`.
3. Attach benchmark/results artifacts if needed.

