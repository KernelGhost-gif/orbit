#!/usr/bin/env bash
set -euo pipefail

if grep -RInE 'todo!\(|unimplemented!\(|implement later' crates; then
  echo "Forbidden placeholder found in implementation crates." >&2
  exit 1
fi

# Reject invoking the forbidden external runtimes/network tools; registry URLs and OCI
# media types are data formats and are deliberately not treated as shell invocations.
if grep -RInE 'Command::new\("(docker|containerd|runc|ip|iptables|mount)"\)' crates; then
  echo "Forbidden external runtime/tool invocation found in implementation crates." >&2
  exit 1
fi

if grep -RInE '^[[:space:]]*(openraft|raft-rs)[[:space:]]*=' crates --include='Cargo.toml'; then
  echo "Forbidden Raft wrapper dependency found in crate manifests." >&2
  exit 1
fi

if ! grep -Rqs 'AUDIT_ARCH_X86_64' crates/orbit-runtime/src; then
  echo "Missing x86_64 seccomp architecture guard." >&2
  exit 1
fi
if ! grep -Rqs 'AUDIT_ARCH_AARCH64' crates/orbit-runtime/src; then
  echo "Missing AArch64 seccomp architecture guard." >&2
  exit 1
fi
if ! grep -Rqs 'sync_data' crates/orbit-consensus/src; then
  echo "WAL durability barrier is missing." >&2
  exit 1
fi
echo "Static source checks passed. This is not a container-escape certification."
