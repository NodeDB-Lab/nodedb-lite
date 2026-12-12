# Changelog

All notable changes to NodeDB Lite are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
NodeDB Lite uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.2.0] - 2026-12-12

Built on NodeDB 0.7.0 crates and `pagedb 0.2.0`. Adds SQL transactions with savepoints, snapshot reads, open modes, secure deletion, parallel graph edges, and memory-resilient full-text search.

### ⚠️ Breaking changes

- **0.2.0 cannot open a 0.1.x store.** The `pagedb 0.2.0` on-disk format changed. Start on an empty store.

### Added

- **Transactions and savepoints:** `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE SAVEPOINT`, and `ROLLBACK TO SAVEPOINT` via `NodeDbLite::session` and `NodeDbLite::begin`.
- **Snapshot reads:** `NodeDbLite::read_snapshot` provides a consistent read-only cut across SQL and every engine API, with conflict detection (`40001`).
- **Store open modes:** `OpenMode::{Create, OpenExisting, ReadOnly}`, `open_existing_at_path`, and `open_read_only` in Rust, C FFI, and JNI.
- **Secure erasure:** `document_purge` removes a document and all derived index entries; `LiteConfig::secure_delete` overwrites freed pages on disk; encryption keys zeroize on drop.
- **Parallel graph edges and weights:** `graph_insert_edge_with_id` and weighted edge queries matching Origin 0.7.0.
- **FTS resilience and health:** full-text indexing gracefully degrades under memory pressure without blocking writes, reported via `NodeDbLite::health()`.

### Changed

- **Origin 0.7.0 parity:** aligned SQL three-valued `NULL` logic, `ANY`/`ALL` comparisons, KV expression updates, and sync with Origin 0.7.0.
- **Engine memory isolation:** memory pressure in one engine no longer blocks writes to healthy engines.

---

## [0.1.0] - 2026-10-16

First release. Embedded NodeDB for Linux, macOS, Windows, Android and the browser, built on NodeDB 0.6.2 crates and pagedb 0.1.

### Fixed

- **Vector index:** search found nothing after the last vector was deleted.
- **Full-text search:** each reopen rebuilt the index on top of the old memory reservation, so the memory budget ran out.

---

[0.2.0]: https://github.com/NodeDB-Lab/nodedb-lite/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/NodeDB-Lab/nodedb-lite/releases/tag/v0.1.0
