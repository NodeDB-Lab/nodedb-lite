// SPDX-License-Identifier: Apache-2.0
//! Vector-primary statements inside a transaction block.
//!
//! The block's native candidate stages the rows. The block keeps the vector
//! changes of each index, and its COMMIT prepares them in its one batch.
//! Each statement reads the rows and vectors the block staged before it.

use super::apply::{Applied, Current, Target, apply};
use super::common::index_key;
use super::metadata::RowMetadata;
use super::statement::VectorStatement;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::policy::DocumentWritePolicy;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::block::{BlockState, TxnBlock};
use crate::query::txn::vector::StagedVectors;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;
use std::collections::BTreeMap;

/// One vector-primary statement of a block.
pub(super) struct BlockStatement<'a> {
    pub(super) collection: &'a str,
    pub(super) field: &'a str,
    pub(super) statement: VectorStatement,
    pub(super) options: DocumentWriteOptions<'a>,
}

/// Stage one vector-primary statement into `block`.
///
/// The block takes the vector preparation lease at its first vector write
/// and keeps it to its end.
pub(super) async fn stage<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    block: &TxnBlock,
    request: BlockStatement<'_>,
) -> Result<QueryResult, LiteError> {
    let BlockStatement {
        collection,
        field,
        statement,
        options,
    } = request;
    // A truncate deletes every row and vector here. COMMIT restarts the
    // graph empty when no later write of the block leaves a vector.
    let truncate = matches!(statement, VectorStatement::Truncate);
    let policy = DocumentWritePolicy::compile(collection, options.write_check)?;
    let metadata = RowMetadata::read(engine, collection, field).await?;
    let key = index_key(collection, field);
    let durable = crate::engine::vector::durable::load_collection(&*engine.storage, &key).await?;
    let mut state = block.state()?;
    state.begin_write(engine, permit).await?;
    state.hold_vector_lease(engine).await;
    let BlockState {
        history, vectors, ..
    } = &mut *state;
    let history = history.as_mut().ok_or_else(|| LiteError::Corrupted {
        detail: format!("a vector write to '{collection}' found its block without a candidate"),
    })?;
    history.join(engine, collection).await?;
    // Acquire native content exclusion before scans and identity checks.
    history.apply(&mut engine.crdt.lock_or_recover(), collection, &[])?;
    let staged = vectors
        .entry(key.clone())
        .or_insert_with(|| StagedVectors::new(collection, field));
    let mut current_vectors: BTreeMap<String, Vec<f32>> = durable.into_iter().collect();
    for (id, vector) in staged.finals() {
        match vector {
            Some(vector) => {
                current_vectors.insert(id, vector);
            }
            None => {
                current_vectors.remove(&id);
            }
        }
    }
    let mut rows: BTreeMap<String, loro::LoroValue> = {
        let native = engine.crdt.lock_or_recover();
        native
            .list_ids(collection)
            .into_iter()
            .filter_map(|id| native.read_document(collection, &id).map(|row| (id, row)))
            .collect()
    };
    for (id, row) in history.candidate_rows(collection).unwrap_or_default() {
        match row {
            Some(row) => {
                rows.insert(id, row);
            }
            None => {
                rows.remove(&id);
            }
        }
    }
    let primary = staged
        .primary
        .clone()
        .or_else(|| metadata.primary.clone())
        .or_else(|| {
            engine
                .vector_state
                .per_index_config
                .lock_or_recover()
                .get(&key)
                .cloned()
        });
    let Applied {
        result,
        mutations,
        outbound_rows,
        primary,
        ..
    } = apply(
        engine,
        history,
        Target {
            collection,
            field,
            metadata: &metadata,
            policy: &policy,
        },
        Current {
            rows: &mut rows,
            vectors: &mut current_vectors,
            primary,
        },
        statement,
        options,
    )?;
    staged.mutations.extend(mutations);
    staged.outbound.extend(outbound_rows);
    staged.primary = primary;
    staged.reset |= truncate;
    Ok(result)
}
