// SPDX-License-Identifier: Apache-2.0
//! Private statement preparation and owned source publication.

use super::apply::{Applied, Current, Target, apply};
use super::common::index_key;
use super::metadata::RowMetadata;
use super::write::DirectWriteArgs;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::vector::prepared_source::PreparedVectorSource;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::policy::DocumentWritePolicy;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::{UpdateValue, VectorWriteTargets};
use nodedb_types::result::QueryResult;
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) enum VectorStatement {
    Write(Vec<DirectWriteArgs>),
    Update {
        targets: VectorWriteTargets,
        vector: Option<Vec<f32>>,
        patch: Vec<(String, UpdateValue)>,
    },
    Delete(VectorWriteTargets),
    Truncate,
}

/// Run one vector-primary statement on `collection`'s `field` index.
///
/// Inside a transaction block, the block owning `permit` stages the rows and
/// vectors, and its COMMIT publishes them. Otherwise the statement commits
/// its rows, its vectors and its outbound entries in one storage batch.
pub(crate) async fn execute<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    field: &str,
    statement: VectorStatement,
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(block) = engine.txn_blocks.block_for(permit) {
        return super::block::stage(
            engine,
            permit,
            &block,
            super::block::BlockStatement {
                collection,
                field,
                statement,
                options,
            },
        )
        .await;
    }
    let policy = DocumentWritePolicy::compile(collection, options.write_check)?;
    let lease = engine.vector_state.prepare_source_lease().await;
    let metadata = RowMetadata::read(engine, collection, field).await?;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    // Acquire native content exclusion before scans and identity checks.
    history.apply(&mut engine.crdt.lock_or_recover(), collection, &[])?;
    let key = index_key(collection, field);
    let mut vectors: BTreeMap<String, Vec<f32>> =
        crate::engine::vector::durable::load_collection(&*engine.storage, &key)
            .await?
            .into_iter()
            .collect();
    let mut rows: BTreeMap<String, loro::LoroValue> = {
        let native = engine.crdt.lock_or_recover();
        native
            .list_ids(collection)
            .into_iter()
            .filter_map(|id| native.read_document(collection, &id).map(|row| (id, row)))
            .collect()
    };
    let primary = metadata.primary.clone().or_else(|| {
        engine
            .vector_state
            .per_index_config
            .lock_or_recover()
            .get(&key)
            .cloned()
    });
    let gate = engine
        .sync_gate
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let truncate = matches!(&statement, VectorStatement::Truncate);
    let Applied {
        result,
        mutations,
        touched,
        outbound_rows,
        primary,
    } = apply(
        engine,
        &mut history,
        Target {
            collection,
            field,
            metadata: &metadata,
            policy: &policy,
        },
        Current {
            rows: &mut rows,
            vectors: &mut vectors,
            primary,
        },
        statement,
        options,
    )?;
    if !touched && mutations.is_empty() && !truncate {
        return Ok(result);
    }
    let mut vector = PreparedVectorSource::prepare(
        Arc::clone(&engine.vector_state),
        lease,
        key,
        mutations,
        primary,
    )
    .await?;
    if truncate {
        vector.reset_empty()?;
    }
    let writes = vector.take_writes();
    let Some(mut source) = history.prepare(engine, collection).await? else {
        return Err(LiteError::Corrupted {
            detail: format!("vector statement for '{collection}' lost its native candidate"),
        });
    };
    source.writes.extend(writes);
    source.retained_guards.push(Box::new(vector.retain_lease()));
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(queue) =
        super::outbound::prepare(engine, collection, field, outbound_rows, gate).await?
    {
        source
            .native_queues
            .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(queue));
    }
    #[cfg(target_arch = "wasm32")]
    let _ = (outbound_rows, gate);
    source.with_publication(vector).execute().await?;
    Ok(result)
}
