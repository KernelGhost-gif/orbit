# ADR 0001: single-threaded re-exec boundary

Status: accepted

Context: invoking fork from a multithreaded Tokio process and running allocator, logging, filesystem, or Rust runtime code in the child can deadlock on locks held by threads that do not exist in the child. A child must not continue through inherited Tokio state.

Decision: the future supervisor will spawn a stopped helper using clone3 or an equivalent controlled mechanism, complete user namespace maps and cgroup placement in the parent, then release a single-threaded helper that performs kernel setup and execve. Child setup must not call into an inherited async runtime. The current repository provides child-side primitives but not the supervisor handshake.

Consequences: runtime creation stays separate from API and scheduling threads. The parent/child protocol must have explicit setup status, abort, timeout and descriptor ownership; every failure path must reap the child and remove partially created cgroups/mounts.
