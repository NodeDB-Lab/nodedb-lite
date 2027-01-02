# Changelog

All notable changes to NodeDB Lite are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
NodeDB Lite uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.2.3] - 2027-01-02

Row-level security write hardening, cross-device CRDT sync fidelity, modular Cargo features, key-value memory governance, and NodeDB 0.7.3 compatibility.

### Added

- **Shared transaction interface:** atomic multi-statement transactions with automatic rollback on drop and retryable serialization conflict detection across the shared Rust client API.
- **Modular Cargo feature flags:** disable optional engines (`sql`, `vector`, `fts`, `graph`, `spatial`, `columnar`, `array`) and sync transport at compile time for smaller binaries, with startup checks refusing stores that contain disabled engines.
- **Key-value memory governance and automatic TTL cleanup:** byte-budgeted key-value read cache eviction, governor memory accounting with smooth write-buffer auto-flushing and emergency backpressure, and background TTL expiration sweeps.
- **Configurable storage buffer pool:** configure the embedded page store buffer pool size per database instance.
- **Cursor-paginated document listing and health signals:** enumerate document IDs with cursor pagination and surface storage write errors and saturated sync queues in health checks.

### Improved

- **Faster strict document queries and writes:** single-primary-key reads and writes inside SQL transactions use direct point lookups, and non-text strict collections skip unused full-text and sparse-vector indexing work.
- **NodeDB 0.7.3 compatibility:** aligned all shared engine, query, and client dependencies to NodeDB 0.7.3, including indexed document range scans, hybrid reciprocal-rank search, and strict numeric-versus-text SQL comparison semantics.

### Fixed

- **Row-level security write enforcement:** check row-level access policies against both existing stored rows and incoming rows across SQL updates, upserts, conflict updates, native key-value writes, document batches, and incoming remote sync updates so callers cannot overwrite rows owned by another user or tenant.
- **Cross-device sync fidelity:** import remote CRDT history on sync pushes and snapshots so concurrent edits across devices merge cleanly instead of overwriting each other, and preserve unsent local edits when remote rows arrive before local changes are pushed.
- **Reliability and shutdown safety:** stop remote rows from echoing back as outbound sync deltas, wait for in-flight commit tasks during shutdown, release transaction block drivers on dropped commits, advance compare-and-swap versions consistently across batch, vector, and transaction writes, support `IF NOT EXISTS` and `TIMESTAMPTZ` keys on timeseries collections, and guard array sync emission and async deletes.

---

## [0.2.2] - 2026-12-22

Offline row-level security, JWKS token verification, atomic versioned document updates, and NodeDB 0.7.2 compatibility.

### Added

- **Offline row-level security:** enforce per-user access policies directly on the embedded store across Rust, C/mobile FFI, and WebAssembly.
- **JWKS authentication and caching:** verify signed JSON Web Tokens locally with automatic key caching, TTL refresh, and stale-grace fallback, and enforce access policies on synced updates.
- **Atomic versioned document updates:** read documents with their version token and apply conditional compare-and-swap updates atomically, alongside batched collection registration.

### Improved

- **Faster local flushes and lower overhead:** flush only dirty collections with incremental memory accounting and non-blocking write coordination.

### Fixed

- **Complete vector erasure on purge:** ensure evicted vector indexes are reloaded before committing a document purge so deleted entries never linger on disk.
- **NodeDB 0.7.2 compatibility:** aligned all shared engine and client dependencies to NodeDB 0.7.2.

---

## [0.2.1] - 2026-12-14

Sync TLS/auth lifecycle, CRDT state isolation, and local-only write scaling release.

### Added

- **Sync TLS & auth lifecycle:** `wss://` rustls TLS transport, persisted JWT credentials with `push_paused_for_auth` pause/resume on `AuthExpired`, `NodeDbLite` sync handle & shape APIs, and C FFI / JNI / Kotlin sync bindings.

### Fixed

- **CRDT sync isolation:** isolated `sync_states` authoring `LoroDoc` from local `ShapeSnapshot` view imports to eliminate `DeltaAck::Gap` loops after reconnect, and restricted sync push pause to auth-expiry errors rather than per-operation RLS rejections.
- **Local-only write scaling:** replaced whole-collection `LoroDoc` forks on `sync_enabled: false` collections with copy-on-write `imbl::OrdMap` snapshots and `O(K)` incremental `live_ids` updates, eliminating quadratic write slowdown on large local stores.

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

[0.2.2]: https://github.com/NodeDB-Lab/nodedb-lite/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/NodeDB-Lab/nodedb-lite/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/NodeDB-Lab/nodedb-lite/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/NodeDB-Lab/nodedb-lite/releases/tag/v0.1.0
