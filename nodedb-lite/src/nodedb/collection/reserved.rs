// SPDX-License-Identifier: Apache-2.0

//! Collection names Lite keeps for its own state.
//!
//! Lite stores internal rows in collections whose names start with `__`,
//! such as the graph edge rows in `__edges__<collection>`. A caller never
//! names one: every public read, write and DDL entry point refuses it with
//! [`check_user_collection`]. Internal paths (sync import, graph edge units,
//! rebuilds, purge) write through the shared helpers below that boundary.

use crate::error::LiteError;

/// The prefix of every collection that holds Lite's internal state.
pub const RESERVED_COLLECTION_PREFIX: &str = "__";

/// Whether `name` is a collection that holds Lite's internal state.
pub fn is_reserved_collection(name: &str) -> bool {
    name.starts_with(RESERVED_COLLECTION_PREFIX)
}

/// Refuse `name` when it is a reserved collection.
///
/// Every user-facing entry point calls this before it reads or writes
/// `name`. The error maps to `AUTHORIZATION_DENIED`, SQLSTATE `42501`, the
/// class Origin gives a caller that addresses its internal catalog.
pub fn check_user_collection(name: &str) -> Result<(), LiteError> {
    if is_reserved_collection(name) {
        return Err(LiteError::ReservedCollection {
            collection: name.to_string(),
        });
    }
    Ok(())
}

#[cfg(all(test, feature = "graph"))]
mod tests {
    use super::*;
    use crate::engine::graph::edge::{EDGE_CRDT_PREFIX, edge_crdt_collection};

    #[test]
    fn edge_collections_are_reserved() {
        assert!(EDGE_CRDT_PREFIX.starts_with(RESERVED_COLLECTION_PREFIX));
        assert!(is_reserved_collection(&edge_crdt_collection("g")));
        assert!(is_reserved_collection("__nodes"));
    }

    #[test]
    fn user_names_pass_and_reserved_names_fail() {
        assert!(check_user_collection("notes").is_ok());
        assert!(check_user_collection("_single").is_ok());
        assert!(check_user_collection("a__b").is_ok());
        match check_user_collection("__edges__g") {
            Err(LiteError::ReservedCollection { collection }) => {
                assert_eq!(collection, "__edges__g");
            }
            other => panic!("expected ReservedCollection, got {other:?}"),
        }
    }
}
