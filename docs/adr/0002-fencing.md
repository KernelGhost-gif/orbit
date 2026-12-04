# ADR 0002: monotonic resource fencing

Status: accepted

Context: node-local leases and wall-clock expiry are unsafe under clock skew, asymmetric partitions and delayed messages. A former leader or zombie supervisor may resume after a new leader has taken over.

Decision: control-plane commands carry a fencing token composed of the committed consensus term and log index. Agents persist the highest accepted token and reject older or equal tokens for a resource. Storage systems must independently enforce the token for durable volume writes.

Consequences: a fencing token is not a substitute for consensus commit. The current SQLite implementation demonstrates persistent local rejection only; distributed token issuance and storage-side enforcement are not yet complete.
