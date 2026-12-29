// SPDX-License-Identifier: Apache-2.0

//! The `NodeDb` calls of a [`Transaction`](crate::nodedb::Transaction).
//!
//! - `handle`: the public methods of the block handle.
//! - `scoped`: the scope every call runs in.
//! - `document` / `vector` / `graph` / `search`: the staged calls, one
//!   file per domain.

mod document;
#[cfg(feature = "graph")]
mod graph;
mod handle;
mod scoped;
#[cfg(feature = "fts")]
mod search;
#[cfg(feature = "vector")]
mod vector;
