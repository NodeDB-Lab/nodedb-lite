// SPDX-License-Identifier: Apache-2.0

//! The target of a set write: `INSERT ... SELECT`, `UPDATE ... FROM` and
//! `MERGE`.
//!
//! The shared planner admits a set write only into a schemaless or strict
//! document collection. Each statement plans one mutation per target row
//! from the target's current rows, then applies them through the document
//! unit. Inside a transaction block the unit stages the mutations, and the
//! target rows the planner reads include the block's own writes.

use std::collections::HashMap;

use nodedb_sql::types::ResolvedReturning;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{
    self, DocumentMutation, DocumentTarget, DocumentWriteOptions,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The current rows a set write plans over, each with the target that names it.
pub(in crate::query::visitor) type TargetRows = Vec<(DocumentTarget, HashMap<String, Value>)>;

/// What one set write writes into.
pub(in crate::query::visitor) struct SetWrite<'a> {
    pub(in crate::query::visitor) collection: &'a str,
    pub(in crate::query::visitor) command: &'static str,
    pub(in crate::query::visitor) returning: Option<&'a ResolvedReturning>,
    /// Whether the planner reads the target rows. `INSERT ... SELECT` does not.
    pub(in crate::query::visitor) reads_targets: bool,
}

/// Plan and apply one set write. `plan` turns the target rows into the
/// statement's mutations.
pub(in crate::query::visitor) async fn run<S, P>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    write: SetWrite<'_>,
    plan: P,
) -> Result<QueryResult, LiteError>
where
    S: StorageEngine,
    P: FnOnce(&TargetRows) -> Result<Vec<DocumentMutation>, LiteError>,
{
    // A current read on a block's task merges the block's writes.
    let targets = if write.reads_targets {
        crate::query::document_ops::sets::read_documents(
            engine,
            write.collection,
            nodedb_types::SystemTimeScope::Current,
        )
        .await?
    } else {
        Vec::new()
    };
    let mutations = plan(&targets)?;
    unit::execute_admitted(
        engine,
        permit,
        write.collection,
        mutations,
        DocumentWriteOptions::sql(write.command, write.returning),
    )
    .await
}
