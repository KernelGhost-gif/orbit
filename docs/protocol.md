# ORBIT protocol notes

## Node identity and revisions

Every node registration supplies a stable node ID, network endpoint, architecture, CPU count, RAM and disk capacity. Production identity must be cryptographically authenticated; the current schema does not define a PKI or credential rotation protocol.

Desired state is revisioned and monotonically increases. An agent reports its last applied revision and receives only commands fenced by the corresponding committed control-plane term and log index.

## Fencing

A resource mutation carries a lexicographically ordered pair: Raft term, then log index. Agents persist the highest accepted pair before applying a command. Lower or equal pairs are rejected. A local database check is necessary but not sufficient: volume backends must enforce fencing at the storage boundary to protect against a dead or partitioned process retaining an open file descriptor.

## WAL frame

All integer fields are little-endian. A record consists of a 4-byte ORBW magic, 8-byte term, 8-byte index, 4-byte payload length, 4-byte CRC32 of payload, followed by the payload. Current implementation caps records at 16 MiB. A short final header or payload is treated as a torn tail and truncated; a complete checksum mismatch is a hard corruption error.

## RPC contract

proto/orbit.proto defines planned request/response and streaming services for consensus, node registration, desired-state delivery, agent commands, logs and telemetry. The current API implementation is HTTP/WebSocket only; protobuf code generation, gRPC transport, auth and service handlers remain future integration work.
