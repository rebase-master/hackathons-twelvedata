# 0001 Storage: SQLite in WAL mode

**Context.** The engine is one process on one host. Rules, alerts, firing state and `EVAL:` stream state must survive `kill -9` and a restart, and an alert and the state that caused it must be written atomically. A separate database server adds a network hop, a second deployment and a failure mode without buying anything at this scale.

**Decision.** Store everything in one SQLite file on a Fly.io volume, opened through the pure-Go driver `modernc.org/sqlite` (no cgo, so the binary cross-compiles and ships as a static image). The database runs in WAL mode with `synchronous=NORMAL`, `busy_timeout=5000` and `foreign_keys=ON`. All writes go through one writer connection; reads use a separate pool.

**Consequence.** Durability and atomicity come from SQLite transactions with no extra infrastructure. In WAL mode with `synchronous=NORMAL` a committed transaction is in the WAL file before `COMMIT` returns, so a killed process loses nothing; only a host power loss can drop the last commits. Write throughput is bounded by one writer, which is why every source batches its work into one transaction per call. The engine runs as a single instance.
