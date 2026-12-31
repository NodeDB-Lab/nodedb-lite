// SPDX-License-Identifier: Apache-2.0
//! Prepare one ordered KV statement and its complete reply before its receipt.

use crate::error::LiteError;
use crate::query::document_ops::{
    policy::{DocumentWritePolicy, RowWritePolicies},
    returning::prepare_result_ordered,
    unit::DocumentWriteOptions,
};
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::{
    body::{encode_kv_body, kv_body_columns, kv_read_row},
    reads::{decode_value, encode_value, is_expired, kv_key},
    source,
};
use crate::query::txn::kv::StagedState;
use crate::storage::engine::{StorageEngine, WriteOp};
use nodedb_physical::physical_plan::{KvBatchIntent, UpdateValue};
use nodedb_sql::types::filter::Filter;
use nodedb_types::{Namespace, Value, result::QueryResult};
use std::collections::HashMap;

pub(crate) enum Targets {
    Keys(Vec<Vec<u8>>),
    Matching(Vec<Filter>),
}

/// The live expiry and body at storage key `key`. Inside a block, the
/// block's staged entry answers for a key it wrote.
async fn live<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    key: &[u8],
) -> Result<Option<(u64, Vec<u8>)>, LiteError> {
    match crate::query::txn::kv::scoped_live(key)? {
        StagedState::Value { deadline, body } => return Ok(Some((deadline, body))),
        StagedState::Deleted => return Ok(None),
        StagedState::Unstaged => {}
    }
    let raw = engine
        .storage
        .get(Namespace::Kv, key)
        .await
        .map_err(|error| LiteError::Storage {
            detail: error.to_string(),
        })?;
    raw.map(|raw| {
        let (deadline, body) = decode_value(&raw).ok_or_else(|| LiteError::Corrupted {
            detail: "KV entry lacks its expiry prefix".into(),
        })?;
        Ok((!is_expired(deadline)).then(|| (deadline, body.to_vec())))
    })
    .transpose()
    .map(Option::flatten)
}

/// The persisted metadata of KV collection `collection`. `None` when it
/// has none.
async fn collection_meta<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<crate::nodedb::collection::CollectionMeta>, LiteError> {
    let key = format!("collection:{collection}");
    let Some(bytes) = engine
        .storage
        .get(Namespace::Meta, key.as_bytes())
        .await
        .map_err(|error| LiteError::Storage {
            detail: error.to_string(),
        })?
    else {
        return Ok(None);
    };
    sonic_rs::from_slice(&bytes)
        .map(Some)
        .map_err(|error| LiteError::Serialization {
            detail: format!("decode KV collection '{collection}': {error}"),
        })
}

/// The column names KV collection `collection` declares, in schema order.
/// Empty for a collection that declares no schema.
pub(crate) async fn declared_columns<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Vec<String>, LiteError> {
    let Some(meta) = collection_meta(engine, collection).await? else {
        return Ok(Vec::new());
    };
    Ok(declared_schema(collection, &meta)?
        .map(|columns| columns.into_iter().map(|column| column.name).collect())
        .unwrap_or_default())
}

/// The row keys a read of KV collection `collection` carries its declared
/// columns under, each beside its declared name, in schema order. The
/// primary key column reads the stored key under `key`. Without a schema
/// the row holds `key` and the declared fields. `None` when `collection` is
/// not a KV collection.
pub(crate) async fn declared_row_keys<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<Vec<(String, String)>>, LiteError> {
    let Some(meta) = collection_meta(engine, collection).await? else {
        return Ok(None);
    };
    if meta.collection_type != "kv" {
        return Ok(None);
    }
    let columns = match declared_schema(collection, &meta)? {
        Some(columns) => columns
            .into_iter()
            .map(|column| {
                let key = if column.primary_key {
                    "key".to_string()
                } else {
                    column.name.clone()
                };
                (key, column.name)
            })
            .collect(),
        None => std::iter::once(("key".to_string(), "key".to_string()))
            .chain(
                meta.fields
                    .into_iter()
                    .filter(|(name, _)| name != "key")
                    .map(|(name, _)| (name.clone(), name)),
            )
            .collect(),
    };
    Ok(Some(columns))
}

async fn source_columns<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Vec<String>, LiteError> {
    let Some(meta) = collection_meta(engine, collection).await? else {
        return Ok(Vec::new());
    };
    match declared_schema(collection, &meta)? {
        Some(columns) => Ok(columns
            .into_iter()
            .map(|column| {
                if column.primary_key {
                    "key".into()
                } else {
                    column.name
                }
            })
            .collect()),
        None => Ok(meta.fields.into_iter().map(|(name, _)| name).collect()),
    }
}

/// The columns KV collection `collection` declares in `meta`. `None` for a
/// collection that declares no schema.
fn declared_schema(
    collection: &str,
    meta: &crate::nodedb::collection::CollectionMeta,
) -> Result<Option<Vec<nodedb_types::columnar::ColumnDef>>, LiteError> {
    if let Some(descriptor) = &meta.descriptor_json {
        let descriptor: nodedb_types::sync::wire::CollectionDescriptor =
            sonic_rs::from_str(descriptor).map_err(|error| LiteError::Serialization {
                detail: format!("decode KV descriptor '{collection}': {error}"),
            })?;
        if let nodedb_types::collection::CollectionType::KeyValue(config) =
            descriptor.collection_type
        {
            return Ok(Some(config.schema.columns));
        }
    }
    Ok(
        crate::query::catalog_columns::parse_kv_config(meta.config_json.as_deref())
            .map(|config| config.schema.columns),
    )
}

pub(crate) async fn insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    entries: &[(Vec<u8>, Vec<u8>)],
    entry_ttls_ms: &[u64],
    intent: &KvBatchIntent,
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    source::ordered(engine, async {
        let explicit_policy = DocumentWritePolicy::compile(collection, options.write_check)?;
        let row_policies = RowWritePolicies::compile(engine, collection)?;
        let crs = engine.crs_context();
        let now = crate::runtime::now_millis();
        let mut planned: Vec<(Vec<u8>, u64, Vec<u8>)> = Vec::new();
        let mut slots: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut images = Vec::new();
        let mut inserted = false;
        for (idx, (key, incoming)) in entries.iter().enumerate() {
            let entry_ttl_ms = entry_ttls_ms.get(idx).copied().unwrap_or(0);
            let deadline = if entry_ttl_ms == 0 {
                0
            } else {
                now.saturating_add(entry_ttl_ms)
            };
            let storage_key = kv_key(collection, key);
            let position = slots.get(&storage_key).copied();
            let current = match position.and_then(|position| planned.get(position)) {
                Some((_, expiry, body)) => Some((*expiry, body.clone())),
                None => live(engine, &storage_key).await?,
            };
            if current.is_some() {
                match intent {
                    KvBatchIntent::Insert => {
                        return Err(LiteError::BadRequest {
                            detail: format!(
                                "unique_violation: key already exists in collection '{collection}'"
                            ),
                        });
                    }
                    KvBatchIntent::InsertIfAbsent => continue,
                    _ => {}
                }
            }
            inserted |= current.is_none();
            let prior_image = match &current {
                Some((_, stored)) => Some(Value::Object(kv_read_row(key, stored)?)),
                None => None,
            };
            if let Some(before) = &prior_image {
                explicit_policy.admit(before, &crs)?;
            }
            let (expiry, body) = match (intent, current) {
                (KvBatchIntent::Merge { updates, .. }, Some((old_expiry, stored))) => {
                    let (mut row, shape) = kv_body_columns(&stored)?;
                    let (excluded, _) = kv_body_columns(incoming)?;
                    crate::query::on_conflict::apply_patch(&mut row, updates, &excluded, &crs)?;
                    (
                        if entry_ttl_ms == 0 {
                            old_expiry
                        } else {
                            deadline
                        },
                        encode_kv_body(row, shape)?,
                    )
                }
                _ => (deadline, incoming.clone()),
            };
            let image = Value::Object(kv_read_row(key, &body)?);
            explicit_policy.admit(&image, &crs)?;
            row_policies.admit_write(prior_image.as_ref(), &image, &crs)?;
            images.push(image);
            match position.and_then(|position| planned.get_mut(position)) {
                Some(entry) => {
                    entry.1 = expiry;
                    entry.2 = body;
                }
                None => {
                    slots.insert(storage_key.clone(), planned.len());
                    planned.push((storage_key, expiry, body));
                }
            }
        }
        // Point and SQL merges fold INSERT/UPDATE outcomes. Batch merges keep INSERT.
        let options = DocumentWriteOptions {
            command: if options.command == "UPDATE" && (inserted || images.is_empty()) {
                "INSERT"
            } else {
                options.command
            },
            ..options
        };
        let columns = source_columns(engine, collection).await?;
        let result = prepare_result_ordered(
            engine,
            &images,
            options,
            images.len() as u64,
            &crs,
            &columns,
        )?;
        let writes = planned
            .into_iter()
            .map(|(key, expiry, body)| WriteOp::Put {
                ns: Namespace::Kv,
                key,
                value: encode_value(expiry, &body),
            })
            .collect();
        persist(engine, writes).await?;
        Ok(result)
    })
    .await
}

pub(crate) async fn modify<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    targets: Targets,
    updates: Option<&[(String, UpdateValue)]>,
    if_present: bool,
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    source::ordered(engine, async {
        let policy = DocumentWritePolicy::compile(collection, options.write_check)?;
        let row_policies = RowWritePolicies::compile(engine, collection)?;
        let crs = engine.crs_context();
        let keys = match targets {
            Targets::Keys(keys) => keys,
            Targets::Matching(filters) => {
                let (rows, keys) =
                    crate::query::kv_ops::sql_read::kv_select_entries(engine, collection).await?;
                let keep = crate::query::visitor::scan_post::filter_mask(&rows, &filters, &crs)?;
                keys.into_iter()
                    .zip(keep)
                    .filter_map(|(key, keep)| keep.then_some(key))
                    .collect()
            }
        };
        let mut images = Vec::new();
        let mut writes = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for key in keys {
            if !seen.insert(key.clone()) {
                continue;
            }
            let storage_key = kv_key(collection, &key);
            let current = live(engine, &storage_key).await?;
            if current.is_none() && (updates.is_none() || if_present) {
                continue;
            }
            let (image, write) = match updates {
                None => {
                    let Some((_, body)) = current else {
                        continue;
                    };
                    let before = Value::Object(kv_read_row(&key, &body)?);
                    policy.admit(&before, &crs)?;
                    (
                        before,
                        WriteOp::Delete {
                            ns: Namespace::Kv,
                            key: storage_key,
                        },
                    )
                }
                Some(updates) => {
                    let prior = match &current {
                        Some((_, stored)) => Some(Value::Object(kv_read_row(&key, stored)?)),
                        None => None,
                    };
                    let expiry = current.as_ref().map_or(0, |(expiry, _)| *expiry);
                    let body = super::row_merge::merge_field_updates(
                        collection,
                        &key,
                        current.as_ref().map(|(_, body)| body.as_slice()),
                        updates,
                        &crs,
                    )?;
                    let after = Value::Object(kv_read_row(&key, &body)?);
                    if let Some(before) = &prior {
                        policy.admit(before, &crs)?;
                    }
                    policy.admit(&after, &crs)?;
                    row_policies.admit_write(prior.as_ref(), &after, &crs)?;
                    (
                        after,
                        WriteOp::Put {
                            ns: Namespace::Kv,
                            key: storage_key,
                            value: encode_value(expiry, &body),
                        },
                    )
                }
            };
            images.push(image);
            writes.push(write);
        }
        let columns = source_columns(engine, collection).await?;
        let result = prepare_result_ordered(
            engine,
            &images,
            options,
            images.len() as u64,
            &crs,
            &columns,
        )?;
        persist(engine, writes).await?;
        Ok(result)
    })
    .await
}

/// Persist the writes of one statement. Inside a block they stage into the
/// block, its unique indexes are checked at once, and its COMMIT persists
/// them.
async fn persist<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    writes: Vec<WriteOp>,
) -> Result<(), LiteError> {
    match crate::query::txn::kv::scoped_block() {
        Some(block) => crate::query::txn::kv::stage_statement(engine, &block, writes).await,
        None => source::commit_engine(engine, writes, None).await,
    }
}

#[cfg(test)]
#[path = "statement_tests.rs"]
mod tests;
