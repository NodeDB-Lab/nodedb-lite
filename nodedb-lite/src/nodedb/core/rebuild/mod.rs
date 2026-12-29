// SPDX-License-Identifier: Apache-2.0

//! Cold-start index rebuild helpers for `NodeDbLite`.
//!
//! Each module handles one index family.
//!
//! - `text` — Ordinary and authoritative FTS recovery.
//! - `columnar_text` — Columnar FTS and system geohash recovery.
//! - `sparse` — Sparse recovery from CRDT and DocumentHistory.
//! - `spatial` — Spatial recovery from CRDT geometry fields.
//! - `graph` — CSR adjacency rebuild (CRDT + GraphHistory)
//! - `graph_edge_migration` — one-time legacy edge CRDT key rewrite

#[cfg(all(feature = "columnar", feature = "fts"))]
mod columnar_text;
#[cfg(feature = "graph")]
pub(super) mod graph;
#[cfg(feature = "graph")]
pub(super) mod graph_edge_migration;
#[cfg(feature = "fts")]
mod sparse;
#[cfg(feature = "spatial")]
mod spatial;
#[cfg(feature = "fts")]
pub(super) mod text;
