# Changelog

All notable changes to NodeDB Lite are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
NodeDB Lite uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

Target release: `0.2.0` (built on NodeDB `0.7.0` crates and `pagedb 0.2.0`).

### Breaking

- **On-disk storage format (`pagedb 0.2.0`):** persistent page headers grow from 24 to 32 bytes to record page birth, increasing authenticated AAD from 50 to 58 bytes. Stores created by `0.1.x` are unreadable and require creating an empty store.

### Added

- **SQL transactions and savepoints:** `LiteSession`, `NodeDbLite::session`, and `NodeDbLite::begin` add `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE SAVEPOINT`, and `ROLLBACK TO SAVEPOINT`.
- **Snapshot isolation (`ReadSnapshot`):** `NodeDbLite::read_snapshot` pins one consistent cut across SQL and every engine API, bounded by `LiteConfig::snapshot_limits` (`SnapshotLimits`). DDL or structural changes invalidate pinned snapshots (`LiteError::SnapshotInvalidated`), and conflicting read-then-write commits return `ErrorCode::WRITE_CONFLICT` (`40001`).
- **Store open modes:** added `OpenMode::{Create, OpenExisting, ReadOnly}`, `NodeDbLite::open_existing_at_path`, and `NodeDbLite::open_read_only`. `nodedb-lite-ffi` adds C exports `nodedb_open_existing` and `nodedb_open_read_only` plus matching JNI entry points.
- **Secure erasure and purge:** added `NodeDbLite::document_purge` to remove a document and its derived entries, and `LiteConfig::secure_delete` so `pagedb` overwrites freed pages and deleted segments.
- **Key zeroization:** `Encryption` wipes passphrases and raw keys on drop, and derived KEKs stay wrapped in `Zeroizing`.
- **FTS resilience and `health()` metrics:** full-text indexing suspends degraded collections and calibrates retained leases under FTS memory pressure instead of crashing writes. `NodeDbLite::health()` reports `text_suspended_count`, `text_stale_count`, and `fts_degraded_collections` on `EnginesHealth`.
- **Directed multigraphs and edge weights:** added parallel edge support via `edge_id` across `NodeDbGraph::graph_insert_edge_with_id`, `Transaction::graph_insert_edge_with_id`, `EdgeWrite`, and `GraphOp::{EdgePut, EdgeDelete}`. `GraphOp::NeighborsMulti` honors `with_weights` using stored `"weight"` edge properties.

### Changed

- **Origin `0.7.0` sync and SQL catchup:** joined filters delegate to Kleene three-valued logic (`FilterOp::Not`), expressions handle `SqlExpr::QuantifiedCompare`, KV field updates evaluate `UpdateValue::Expr` against pre-update row snapshots, and CRDT/rebuild paths preserve parallel `edge_id` keys.
- **Isolated engine backpressure:** write-pressure and eviction checks isolate primary engine memory budgets so unrelated engine pressure does not block healthy engines.

---

## [0.1.0] - 2026-10-16

First release. Embedded NodeDB for Linux, macOS, Windows, Android and the browser, built on NodeDB 0.6.2 crates and pagedb 0.1.

### Fixed

- **Vector index:** search found nothing after the last vector was deleted.
- **Full-text search:** each reopen rebuilt the index on top of the old memory reservation, so the memory budget ran out.

---

[Unreleased]: https://github.com/NodeDB-Lab/nodedb-lite/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/NodeDB-Lab/nodedb-lite/releases/tag/v0.1.0
