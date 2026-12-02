// SPDX-License-Identifier: Apache-2.0

//! Durable per-collection search declarations and revision tombstones.

mod storage;
mod types;

#[cfg(not(target_arch = "wasm32"))]
pub(crate) use storage::declaration_tombstone_op;
pub(crate) use storage::{load_declarations, persist_declaration, persist_declaration_tombstone};
pub(crate) use types::{DECLARATION_FORMAT, SearchDeclaration, SearchDeclarationRecord};
