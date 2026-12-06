# NodeDB-Lite

NodeDB-Lite is an embedded database for edge devices — phones, tablets, browsers, and desktops. It runs vector, graph, document (schemaless and strict), full-text, columnar, timeseries, spatial, key-value, and array engines in-process with sub-millisecond reads, no server required. It works offline-first with CRDT sync to Origin when connectivity returns.

## When to Use

- Mobile apps that need to work offline
- AI agents that need local memory (vectors + graph + documents)
- Browser-based apps (WASM)
- Desktop applications with local-first data
- IoT gateways with intermittent connectivity

## Platforms

| Platform                                  | Backend                   | Binary Size                                                        |
| ----------------------------------------- | ------------------------- | ------------------------------------------------------------------ |
| Linux, macOS, Windows                     | pagedb (file-backed)        | Native                                                             |
| iOS _(in progress — not in 0.2.0)_ | pagedb + C FFI (cbindgen)   | Native _(requires macOS build environment — not yet built or tested)_ |
| Android                                   | pagedb + C FFI + Kotlin/JNI | Native                                                             |
| Browser (WASM)                            | pagedb (in-memory + OPFS)   | ~4.5 MB                                                            |

For the full release posture of each surface and engine, see [lite-support-matrix.md](./lite-support-matrix.md).

## Key Features

- **All engines locally** — Vector search, graph traversal, document CRUD, full-text search, columnar, timeseries, spatial, KV, and ND array run in-process without a network.
- **Sub-millisecond reads** — Hot data lives in memory indexes (HNSW, CSR, Loro)
- **CRDT sync** — CRDT document writes produce deltas. Deltas sync to Origin over WebSocket when online. Multiple devices converge regardless of operation order.
- **Shape subscriptions** — Control what data each device holds: `WHERE user_id = $me`, not the entire database
- **Conflict resolution** — Declarative per-collection policies. SQL constraints (UNIQUE, FK) enforced on Origin at sync time with typed compensation hints back to the device.
- **Encryption at rest** — AES-256-GCM + Argon2id key derivation
- **Memory governance** — Per-engine budgets, pressure levels, LRU eviction
- **SQL** — Executes supported plans locally. See the SQL compatibility matrix for supported operations and limits.

## Same API, Any Runtime

The `NodeDb` trait is identical across Lite and Origin. Application code does not change for operations both runtimes expose. Origin adds distributed SQL execution, on-disk quantized vector storage, distributed search, and cluster graph supersteps. See the support matrix for the Lite-side surface.

```rust
// Works with both NodeDbLite (in-process) and NodeDbRemote (over network)
async fn search(
    db: &dyn NodeDb,
    query: &[f32],
) -> nodedb_types::error::NodeDbResult<Vec<nodedb_types::result::SearchResult>> {
    db.vector_search("articles", query, 10, None, None).await
}
```

Moving from embedded to server is a connection string change, not a rewrite.

## Sync Architecture

```
Offline:    App writes locally -> Loro generates delta -> delta persisted to pagedb
Reconnect:  Device opens WebSocket -> sends vector clock + accumulated deltas
Cloud:      Origin validates (RLS, UNIQUE, FK) -> merges -> pushes back missed changes
Conflict:   Rejected deltas -> dead-letter queue + CompensationHint -> device handles
Converged:  Device and cloud share identical Loro state hash
```

Sync features:

- ACK-based flow control (AIMD)
- CRC32C delta integrity
- JWT token refresh during sync
- Replay dedup and sequence gap detection
- Rate limiting and downstream throttle

## Performance Targets

| Metric                                | Target                  |
| ------------------------------------- | ----------------------- |
| Vector search (1K vectors, 384d, k=5) | < 1ms p99               |
| Graph BFS (10K edges, 2 hops)         | < 1ms p99               |
| Document get                          | < 0.1ms                 |
| Cold start (10K vectors + 100K edges) | < 500ms                 |
| Sync round-trip (single delta)        | < 200ms                 |
| WASM bundle                           | ~4.5 MB                 |
| Mobile memory                         | < 100 MB (configurable) |

## Search Index Declarations

Lite SQL supports one anonymous search declaration per document or strict collection.

```sql
CREATE SEARCH INDEX ON articles (title, body) ANALYZER 'standard' FUZZY false;
DROP SEARCH INDEX IF EXISTS fts_articles;
```

| Clause | Behavior |
| --- | --- |
| Field list | Indexes selected top-level string fields in existing and future rows. |
| `ANALYZER` | Uses a registered analyzer name. The default is `standard`. |
| `FUZZY` | Uses bare `true` or `false`. The default is `false`. |
| Index name | Uses `fts_<collection>`. Quoted collection names preserve case. |
| `DROP` | Reindexes every top-level string field with `standard` and `false` defaults. |
| Collection type | Supports ordinary documents, bitemporal documents, and strict rows. Columnar declarations return an error. |

Declarations persist across reopen, including collections without rows. Duplicate creation returns an error. Missing fields remain eligible for future string values.

Searches continue against the previous index during rebuilding. Coordinated source writes wait for declaration publication. Synchronous mutation APIs return a busy error before mutation.

Cancellation before admission leaves the declaration unchanged. After admission, the owned declaration task continues even when its caller cancels. Runtime termination interrupts tasks, and reopening recovers from persisted declarations.

## FFI and WASM

**C FFI** (`nodedb-lite-ffi`) — C entry points use a cbindgen-generated header. Kotlin/JNI supports Android.

**WASM** (`nodedb-lite-wasm`) — JavaScript/TypeScript API via wasm-bindgen. pagedb runs in-memory with optional OPFS persistence in browsers.

## Related

- [Documents](documents.md) — Schemaless documents with CRDT sync
- [Architecture](architecture.md) — How Origin's execution model differs from Lite
- [Security](security/README.md) — Encryption at rest on Lite devices

[Back to docs](README.md)
