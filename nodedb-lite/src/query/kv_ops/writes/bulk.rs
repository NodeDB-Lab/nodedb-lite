// SPDX-License-Identifier: Apache-2.0
//! Multi-key writes for the KV engine: delete, batch put, truncate.

use nodedb_types::Namespace;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::source::KvTruncate;
use crate::query::truncate::truncated;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::super::indexes::kv_row_deletes;
use super::super::reads::{encode_value, kv_key};

/// Delete: remove keys by primary key list.
pub async fn kv_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    keys: &[Vec<u8>],
) -> Result<QueryResult, LiteError> {
    crate::query::kv_ops::source::ordered(engine, async {
        let ops: Vec<WriteOp> = keys
            .iter()
            .map(|k| WriteOp::Delete {
                ns: Namespace::Kv,
                key: kv_key(collection, k),
            })
            .collect();
        let count = ops.len() as u64;
        crate::query::kv_ops::source::commit_engine(engine, ops, None).await?;
        Ok(QueryResult {
            columns: vec![],
            rows: vec![],
            rows_affected: count,
            command: Some("DELETE".into()),
        })
    })
    .await
}

/// BatchPut: atomically insert/update multiple key-value pairs.
pub async fn kv_batch_put<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    entries: &[(Vec<u8>, Vec<u8>)],
    ttl_ms: u64,
) -> Result<QueryResult, LiteError> {
    crate::query::kv_ops::source::ordered(engine, async {
        let write_check = engine.rls_write_check(collection, crate::auth::RlsOp::Insert)?;
        kv_batch_put_checked_in_order(engine, collection, entries, ttl_ms, &write_check).await
    })
    .await
}

/// Caller must already hold `kv_ops::source::ordered(engine, ...)`.
pub(super) async fn kv_batch_put_checked_in_order<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    entries: &[(Vec<u8>, Vec<u8>)],
    ttl_ms: u64,
    rls_write_check: &nodedb_types::RlsWriteCheck,
) -> Result<QueryResult, LiteError> {
    let explicit_policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
        collection,
        rls_write_check,
    )?;
    let row_policies =
        crate::query::document_ops::policy::RowWritePolicies::compile(engine, collection)?;
    let crs = engine.crs_context();
    let deadline = if ttl_ms > 0 {
        crate::runtime::now_millis().saturating_add(ttl_ms)
    } else {
        0
    };
    let mut ops: Vec<WriteOp> = Vec::with_capacity(entries.len());
    let mut staged: std::collections::HashMap<Vec<u8>, nodedb_types::Value> =
        std::collections::HashMap::with_capacity(entries.len());
    for (k, v) in entries {
        let rkey = kv_key(collection, k);
        let prior = match staged.get(&rkey) {
            Some(prev) => Some(prev.clone()),
            None => match engine
                .storage
                .get(Namespace::Kv, &rkey)
                .await
                .map_err(|e| LiteError::Storage {
                    detail: e.to_string(),
                })? {
                Some(raw) => match super::super::reads::decode_value(&raw) {
                    Some((existing_deadline, existing_body))
                        if !super::super::reads::is_expired(existing_deadline) =>
                    {
                        Some(nodedb_types::Value::Object(
                            crate::query::kv_ops::body::kv_read_row(k, existing_body)?,
                        ))
                    }
                    _ => None,
                },
                None => None,
            },
        };
        if let Some(before) = &prior {
            explicit_policy.admit(before, &crs)?;
        }
        let image = nodedb_types::Value::Object(crate::query::kv_ops::body::kv_read_row(k, v)?);
        explicit_policy.admit(&image, &crs)?;
        row_policies.admit_write(prior.as_ref(), &image, &crs)?;
        staged.insert(rkey.clone(), image);
        ops.push(WriteOp::Put {
            ns: Namespace::Kv,
            key: rkey,
            value: encode_value(deadline, v),
        });
    }
    let count = ops.len() as u64;
    crate::query::kv_ops::source::commit_engine(engine, ops, None).await?;
    Ok(QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: count,
        command: Some("UPSERT".into()),
    })
}

/// Truncate: delete ALL entries in a KV collection and every secondary
/// index entry they produced, and drop the collection's sorted indexes. The
/// collection and its secondary index definitions stay registered. Buffered
/// writes and cached values of the public KV API are forgotten first, so a
/// pending put cannot resurrect a row and a cached value is not served past
/// the clear. Every sparse entry stored under the collection's name, with
/// its source rows, leaves in the same batch.
///
/// The truncate waits for write admission.
pub async fn kv_truncate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    kv_truncate_under(engine, None, collection).await
}

/// [`kv_truncate`] under `permit`. With no permit the truncate waits for
/// write admission and holds it until its commit resolves.
pub(crate) async fn kv_truncate_under<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    if permit.is_some() {
        return truncate_admitted(engine, collection).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = truncate_admitted(engine, collection).await;
    guard.finish(result)
}

/// The truncate of `collection`. The caller holds write admission, which
/// comes before the KV write-order lock.
async fn truncate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    crate::query::kv_ops::source::ordered(engine, async {
        let ops = kv_row_deletes(&*engine.storage, collection).await?;
        let sparse = PreparedSparseClear::prepare(
            &engine.sparse_state,
            engine.storage.as_ref(),
            &[collection],
        )
        .await?;
        let truncate = KvTruncate { collection, sparse };
        crate::query::kv_ops::source::commit_engine(engine, ops, Some(truncate)).await?;
        Ok(truncated())
    })
    .await
}
