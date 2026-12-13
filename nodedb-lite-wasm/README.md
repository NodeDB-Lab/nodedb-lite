# nodedb-lite-wasm

WebAssembly bindings for **NodeDB-Lite**, the embedded variant of NodeDB. Runs in browsers and Node.js. Exposes all eight Lite engines (Vector, Graph, Document schemaless, Document strict, Columnar/Timeseries/Spatial, KV, FTS, Array) through a single `NodeDb` API.

> **Lite only.** This crate packages NodeDB-Lite for WebAssembly. It does not include the Origin server (Tokio, `io_uring`, QUIC). `nodedb-lite-wasm` provides local-first embedded storage, query, vector, graph, FTS, and array engines in the browser. Browser WebSocket sync to Origin is not yet shipped on `wasm32`. Browser apps talking to Origin use Origin's HTTP/WS API with `nodedb-auth` bearer tokens. See the [WASM deployment guide](https://nodedb.dev/docs/wasm).

## Status

Tracks NodeDB Lite `0.2.0` (`v0.1.0` shipped previously). The WASM CI lane runs `cargo check --workspace --target wasm32-unknown-unknown`, `wasm-pack build`, `wasm-pack test --node`, and `wasm-pack test --headless --chrome` on every PR. The npm package is published as `@nodedb-lab/nodedb-lite` on tag release (see `release.yml`).

## Install

```bash
npm install @nodedb-lab/nodedb-lite
```

Local development build:

```bash
cd nodedb-lite/nodedb-lite-wasm
wasm-pack build --target web --release
```

Outputs go to `pkg/`. To consume from a sibling app:

```bash
cd ../my-app
npm link ../nodedb-lite-wasm/pkg
```

A published npm package will be available once the project reaches stable status.

## Quick Start

```javascript
import init, { NodeDbLiteWasm } from "nodedb-lite-wasm";

await init();

// In-memory (volatile across page reloads):
const db = await NodeDbLiteWasm.openInMemory();

// Persistent in browsers with Origin Private File System (requires the `opfs` feature
// and a served Web Worker script built from `pagedb::vfs::opfs::OPFS_WORKER_JS`).
// Pass an explicit passphrase; an empty string opts out of encryption.
// const db = await NodeDbLiteWasm.openPersistent("mydb.pagedb", "./opfs_worker.js", "my-passphrase");
// Also available: openPersistentWithConfig, openPersistentExisting, openPersistentReadOnly,
// openPersistentDiscardingCorruptState.

// Insert a document (fields as a JSON string of nodedb_types::Value):
await db.documentPut(
  "notes",
  "n1",
  JSON.stringify({ title: { String: "Hello" } }),
);

// Retrieve it:
const doc = await db.documentGet("notes", "n1");
console.log(doc);

// Vector search:
await db.vectorInsert("kb", "v1", new Float32Array([1.0, 0.0, 0.0]));
const results = await db.vectorSearch(
  "kb",
  new Float32Array([1.0, 0.0, 0.0]),
  5,
);
console.log(results); // [{ id: "v1", distance: 0.0 }, ...]

// Graph:
const edgeId = await db.graphInsertEdge("social", "alice", "bob", "KNOWS");
const subgraph = await db.graphTraverse("social", "alice", 2);

// Full-text search (field name is required):
const hits = await db.textSearch("posts", "body", "hello world", 10);

// SQL escape hatch:
const result = await db.executeSql("SELECT 1");
console.log(result); // { columns: [...], rows: [...], rows_affected: 0 }
```

## Engines

The WASM build exposes the same engines as native Lite via the typed
`NodeDb` methods (`document_put`, `vector_insert`, `vector_search`,
`graph_insert_edge`, `graph_traverse`, `text_search`, `kv_put`, etc.).
SQL coverage tracks native Lite. See
[`docs/lite-support-matrix.md`](../docs/lite-support-matrix.md) for the
exact list of executed plan variants and documented local limits.
Examples below show DDL syntax accepted locally (`GraphOp` / `MATCH`
patterns and cluster-only statements remain Origin-only).

| Engine          | DDL example                                                    |
| --------------- | -------------------------------------------------------------- |
| Document        | `CREATE COLLECTION docs`                                       |
| Key-Value       | `CREATE KV cache`                                              |
| Vector          | `CREATE VECTOR INDEX idx ON docs METRIC cosine DIM 384`        |
| Full-text       | `CREATE FTS INDEX idx ON docs FIELD body`                      |
| Graph           | `CREATE COLLECTION edges` + `GRAPH INSERT EDGE ...`            |
| Columnar        | `CREATE COLLECTION events WITH (storage = 'columnar')`         |
| Timeseries      | `CREATE COLLECTION metrics WITH (profile = 'timeseries', ...)` |
| Spatial         | `CREATE COLLECTION places WITH (profile = 'spatial', ...)`     |
| Array (NDArray) | `CREATE ARRAY grid DIMS (...) ATTRS (...) TILE_EXTENTS (...)`  |

See the [query language reference](https://nodedb.dev/docs/query-language).

## Origin Sync

`nodedb-lite-wasm` provides local-first embedded storage, query, vector, graph, FTS, and array engines in the browser. Browser WebSocket sync to Origin is not yet shipped on `wasm32`. Browser apps talking to Origin use Origin's HTTP/WS API with `nodedb-auth` bearer tokens.

## Build Targets

```bash
# Browsers (ESM)
wasm-pack build --target web --release

# Node.js
wasm-pack build --target nodejs --release

# Bundlers (webpack, rollup, vite)
wasm-pack build --target bundler --release
```

## Testing

Tests run under Node.js via wasm-pack. From the `nodedb-lite/` workspace root:

```bash
wasm-pack test --node nodedb-lite-wasm
```

The `--node` flag is required (not `--web` or `--headless`) because the tests use
`wasm_bindgen_test_configure!(run_in_node_experimental)` and rely on Node.js
module resolution rather than a browser environment.

To verify the workspace compiles for the wasm32 target before running tests:

```bash
cargo check --workspace --target wasm32-unknown-unknown
```

This command must be run from the `nodedb-lite/` workspace directory.

## Limitations

- **Browser persistence requires OPFS** — use `openPersistent` (or `openPersistentWithConfig`, `openPersistentExisting`, `openPersistentReadOnly`) with the `opfs` Cargo feature and a served `OPFS_WORKER_JS` Web Worker script. In-memory opens (`openInMemory`, `open`, `openWithConfig`) remain volatile. Node.js lacks OPFS and runs in-memory only.
- **Single-threaded host context** — WASM runs in one JS execution context without native thread-per-core `io_uring`. OPFS sync I/O runs inside PageDB's dedicated Web Worker.
- **No native sockets** — storage and networking use browser or Node.js host APIs.
- **No Origin WebSocket sync on `wasm32`** — browser WebSocket sync to Origin is not yet shipped on `wasm32`. Browser apps talking to Origin use Origin's HTTP/WS API with `nodedb-auth` bearer tokens.
- **No cluster role** — `nodedb-lite-wasm` runs as a local embedded database, never as a Raft or vShard member.
- **Bundle size** — measure your own build and gzip before serving.

## Size Optimization

```bash
cargo install wasm-opt
wasm-opt -O4 pkg/nodedb_lite_wasm_bg.wasm -o pkg/nodedb_lite_wasm_bg.wasm
```

Measure before and after on your own build.

## License

Apache-2.0. See the workspace root `LICENSE` file.

## See Also

- [WASM deployment guide](https://nodedb.dev/docs/wasm)
- [NodeDB-Lite](../nodedb-lite/) — native embedded crate
- [NodeDB-Lite FFI](../nodedb-lite-ffi/) — C / Android bindings (iOS lands before 1.0)
