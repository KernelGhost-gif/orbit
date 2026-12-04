#!/usr/bin/env bash
set -euo pipefail
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
(cd dashboard && npm install && npm run build)
