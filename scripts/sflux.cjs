#!/usr/bin/env node

const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");

const repoRoot = path.resolve(__dirname, "..");
const exeName = process.platform === "win32" ? "sflux.exe" : "sflux";

const releaseBin = path.join(repoRoot, "target", "release", exeName);
const debugBin = path.join(repoRoot, "target", "debug", exeName);
const args = process.argv.slice(2);

function runExecutable(exePath, argv) {
  const result = spawnSync(exePath, argv, { stdio: "inherit" });
  process.exit(result.status === null ? 1 : result.status);
}

if (process.env.SFLUX_BIN) {
  runExecutable(process.env.SFLUX_BIN, args);
}

if (fs.existsSync(releaseBin)) {
  runExecutable(releaseBin, args);
}

if (fs.existsSync(debugBin)) {
  runExecutable(debugBin, args);
}

const cargoCheck = spawnSync("cargo", ["--version"], {
  cwd: repoRoot,
  stdio: "ignore",
});

if (cargoCheck.status === 0) {
  const result = spawnSync(
    "cargo",
    ["run", "-p", "sync-server", "--bin", "sflux", "--", ...args],
    {
      cwd: repoRoot,
      stdio: "inherit",
    }
  );
  process.exit(result.status === null ? 1 : result.status);
}

console.error(
  "[sflux] No native binary found and Rust toolchain is unavailable. Install Rust, then run npm rebuild or set SFLUX_BIN."
);
process.exit(1);

