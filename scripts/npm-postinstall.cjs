#!/usr/bin/env node

const { spawnSync } = require("node:child_process");
const path = require("node:path");

const repoRoot = path.resolve(__dirname, "..");

if (process.env.SFLUX_SKIP_BUILD === "1") {
  console.log("[sflux] Skipping native build because SFLUX_SKIP_BUILD=1");
  process.exit(0);
}

const cargoCheck = spawnSync("cargo", ["--version"], {
  cwd: repoRoot,
  stdio: "ignore",
});

if (cargoCheck.status !== 0) {
  console.warn(
    "[sflux] Rust toolchain not found. Install Rust to build the native sflux binary."
  );
  process.exit(0);
}

console.log("[sflux] Building native binary: cargo build -p sync-server --bin sflux --release");
const build = spawnSync(
  "cargo",
  ["build", "-p", "sync-server", "--bin", "sflux", "--release"],
  {
    cwd: repoRoot,
    stdio: "inherit",
  }
);

if (build.status !== 0) {
  process.exit(build.status || 1);
}

