#!/usr/bin/env bash
set -euo pipefail
if grep -RInE 'todo!\(|unimplemented!\(|implement later' crates; then
  echo "Forbidden placeholder found in implementation crates." >&2
  exit 1
fi
if grep -RInE '(^|[^[:alnum:]_])(docker|containerd|runc|iptables|openraft|raft-rs)([^[:alnum:]_]|$)' crates; then
  echo "Forbidden runtime wrapper reference found in implementation crates." >&2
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
