#!/usr/bin/env bash
set -euo pipefail
cargo test -p orbit-consensus --test raft_chaos -- --nocapture
