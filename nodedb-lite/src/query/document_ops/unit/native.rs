// SPDX-License-Identifier: Apache-2.0

//! Private native document mutations for one collection statement.

use nodedb_types::{Namespace, Value, result::QueryResult};

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::assignments::{resolve_updates, resolve_updates_with_excluded};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use nodedb_physical::physical_plan::ValidTimeChange;

use super::super::history_writes::HistoryWrite;
use super::super::policy::{DocumentWritePolicy, native_public_row};
use super::super::returning::prepare_result;
use super::super::row_valid_time::RowValidTimes;
use super::materialize::{decode_fields, protect_primary_key};
use super::request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};
use crate::query::txn::block::BlockState;

/// Run a schemaless document statement on `collection`.
///
/// Inside a transaction block, the block owning `permit` collects the rows,
/// and its COMMIT publishes them. Otherwise the statement commits its own
/// rows in one storage batch.
pub(super) async fn execute<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    mutations: Vec<DocumentMutation>,
    options: DocumentWriteOptions<'_>,
    policy: DocumentWritePolicy,
) -> Result<QueryResult, LiteError> {
    let target = NativeTarget::resolve(engine, collection).await?;
    if let Some(block) = engine.txn_blocks.block_for(permit) {
        let mut state = block.state()?;
        state.begin_write(engine, permit).await?;
        let BlockState {
            history,
            valid_times,
            ..
        } = &mut *state;
        let history = history.as_mut().ok_or_else(|| LiteError::Corrupted {
            detail: format!("a write to '{collection}' found its block without a candidate"),
        })?;
        history.join(engine, collection).await?;
        let keeps_history = history.keeps_history_of(collection);
        let valid_times = valid_times
            .entry(collection.to_owned())
            .or_insert_with(|| RowValidTimes::new(collection, keeps_history));
        let staged = stage(
            engine,
            history,
            valid_times,
            &target,
            mutations,
            options,
            policy,
        )
        .await?;
        return Ok(staged.result);
    }
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    let mut valid_times = RowValidTimes::new(collection, history.keeps_history_of(collection));
    let staged = stage(
        engine,
        &mut history,
        &mut valid_times,
        &target,
        mutations,
        options,
        policy,
    )
    .await?;
    if staged.changed {
        history
            .record_rows(engine, collection, valid_times.intervals())
            .await?;
    }
    Ok(staged.result)
}

/// The identity rules of one native collection.
struct NativeTarget<'c> {
    collection: &'c str,
    declared_crdt: bool,
    primary_key: String,
}

impl<'c> NativeTarget<'c> {
    async fn resolve<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &'c str,
    ) -> Result<Self, LiteError> {
        let metadata = engine
            .storage
            .get(
                Namespace::Meta,
                format!("collection:{collection}").as_bytes(),
            )
            .await?;
        let metadata = metadata
            .as_deref()
            .map(|bytes| {
                sonic_rs::from_slice::<crate::nodedb::CollectionMeta>(bytes).map_err(|error| {
                    LiteError::Corrupted {
                        detail: format!(
                            "collection metadata for '{collection}' is invalid: {error}"
                        ),
                    }
                })
            })
            .transpose()?;
        let declared_crdt = metadata.as_ref().is_some_and(|meta| meta.crdt);
        let primary_key =
            declared_primary_key(collection, metadata.as_ref())?.unwrap_or_else(|| "id".into());
        Ok(Self {
            collection,
            declared_crdt,
            primary_key,
        })
    }
}

/// The outcome of staging one statement's rows.
struct Staged {
    result: QueryResult,
    /// Whether any row changed.
    changed: bool,
}

/// Stage `mutations` into `history`, row by row.
///
/// A row an earlier write of `history` touched reads its candidate image.
/// Any other row reads its live image.
async fn stage<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    history: &mut HistoryWrite,
    valid_times: &mut RowValidTimes,
    target: &NativeTarget<'_>,
    mutations: Vec<DocumentMutation>,
    options: DocumentWriteOptions<'_>,
    policy: DocumentWritePolicy,
) -> Result<Staged, LiteError> {
    let NativeTarget {
        collection,
        declared_crdt,
        primary_key,
    } = target;
    let (collection, declared_crdt, primary_key) =
        (*collection, *declared_crdt, primary_key.clone());
    let mut projected = Vec::new();
    let mut changed_ids = Vec::new();
    let crs = engine.crs_context();
    for mutation in mutations {
        let mut row_fields = if matches!(mutation.target(), DocumentTarget::Row) {
            let body = match &mutation {
                DocumentMutation::Put { body, .. }
                | DocumentMutation::Insert { body, .. }
                | DocumentMutation::Upsert { body, .. } => body,
                DocumentMutation::Update { .. } | DocumentMutation::Delete { .. } => {
                    return Err(LiteError::BadRequest {
                        detail: format!(
                            "native collection '{collection}' requires a document identity for UPDATE or DELETE"
                        ),
                    });
                }
            };
            Some(decode_fields(body)?)
        } else {
            None
        };
        let id = match mutation.target() {
            DocumentTarget::Row => {
                let fields = row_fields.as_ref().ok_or_else(|| LiteError::BadRequest {
                    detail: "row intent requires an INSERT or UPSERT body".into(),
                })?;
                if primary_key == "id" {
                    crate::query::visitor::dml::rows::extract_id(fields)
                } else {
                    let value = fields.get(&primary_key).ok_or_else(|| LiteError::BadRequest {
                        detail: format!("row for '{collection}' omits declared primary-key column '{primary_key}'; supply its materialized value"),
                    })?;
                    declared_key_identity(collection, &primary_key, value)?
                }
            }
            DocumentTarget::DocumentId(id) => id.clone(),
            DocumentTarget::StrictKey(_) => {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "native collection '{collection}' requires a document identity"
                    ),
                });
            }
        };
        let previous = match history.touched_document(collection, &id) {
            Some(candidate) => candidate,
            None => engine
                .crdt
                .lock()
                .map_err(|_| LiteError::LockPoisoned)?
                .read_document(collection, &id),
        };
        let (fields, replace, valid_change) = match mutation {
            DocumentMutation::Put {
                body, valid_time, ..
            } => (
                row_fields
                    .take()
                    .map(Ok)
                    .unwrap_or_else(|| decode_fields(&body))?,
                true,
                valid_time,
            ),
            DocumentMutation::Insert {
                body,
                if_absent,
                valid_time,
                ..
            } => {
                if previous.is_some() {
                    if if_absent {
                        continue;
                    }
                    return Err(LiteError::UniqueViolation {
                        collection: collection.to_owned(),
                        detail: format!("duplicate document identity '{id}'"),
                    });
                }
                (
                    row_fields
                        .take()
                        .map(Ok)
                        .unwrap_or_else(|| decode_fields(&body))?,
                    true,
                    valid_time,
                )
            }
            DocumentMutation::Upsert {
                body,
                on_conflict_updates,
                valid_time,
                ..
            } => {
                let mut incoming = row_fields
                    .take()
                    .map(Ok)
                    .unwrap_or_else(|| decode_fields(&body))?;
                if let Some(value) = incoming.get(&primary_key) {
                    let proposed = declared_key_identity(collection, &primary_key, value)?;
                    if proposed != id {
                        return Err(LiteError::BadRequest {
                            detail: format!(
                                "payload primary-key column '{primary_key}' differs from document identity '{id}'"
                            ),
                        });
                    }
                }
                if let Some(previous) = &previous {
                    let assigns = valid_time.conflict_assigns(!on_conflict_updates.is_empty());
                    let valid_change = valid_time.on_conflict(assigns);
                    if on_conflict_updates.is_empty() {
                        (incoming, declared_crdt, valid_change)
                    } else {
                        if primary_key == "id" {
                            incoming
                                .entry("id".into())
                                .or_insert_with(|| Value::String(id.clone()));
                        }
                        let current = native_public_row(&id, previous)?;
                        let resolved = resolve_updates_with_excluded(
                            &on_conflict_updates,
                            &current,
                            &Value::Object(incoming),
                            &crs,
                        )?;
                        protect_assigned_key(collection, &primary_key, &resolved, &current)?;
                        (resolved, false, valid_change)
                    }
                } else {
                    // An absent key stores the row's interval, or all time.
                    let valid_change = valid_time
                        .row
                        .map(ValidTimeChange::replace_with)
                        .unwrap_or_default();
                    (incoming, true, valid_change)
                }
            }
            DocumentMutation::Update {
                updates,
                valid_time,
                ..
            } => {
                let Some(previous) = &previous else {
                    continue;
                };
                let current = native_public_row(&id, previous)?;
                let resolved = resolve_updates(&updates, &current, &crs)?;
                protect_assigned_key(collection, &primary_key, &resolved, &current)?;
                (resolved, false, valid_time)
            }
            DocumentMutation::Delete { .. } => {
                let Some(previous) = previous else {
                    continue;
                };
                let row = native_public_row(&id, &previous)?;
                policy.admit(&row, &crs)?;
                {
                    let mut native = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                    history.apply(&mut native, collection, &[(&id, CrdtUnitWrite::Delete)])?;
                }
                valid_times.end(&id);
                changed_ids.push(id);
                projected.push(row);
                continue;
            }
        };
        let named = valid_times
            .resolve(&*engine.storage, &id, valid_change)
            .await?;
        let refs = crate::nodedb::convert::loro_fields(&fields)?;
        {
            let mut native = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            let write = if replace {
                CrdtUnitWrite::Upsert(&refs)
            } else {
                CrdtUnitWrite::SetFields(&refs)
            };
            // One row write stages its own delta, so rows with different
            // intervals never share one.
            history.apply_naming(&mut native, collection, &[(&id, write)], named)?;
        }
        let candidate =
            history
                .read_document(collection, &id)
                .ok_or_else(|| LiteError::Corrupted {
                    detail: format!("prepared document '{collection}/{id}' has no postimage"),
                })?;
        let row = native_public_row(&id, &candidate)?;
        policy.admit(&row, &crs)?;
        changed_ids.push(id);
        projected.push(row);
    }
    let affected = u64::try_from(projected.len()).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: "document mutation count exceeds u64".into(),
    })?;
    let result = prepare_result(engine, &projected, options, affected, &crs)?;
    Ok(Staged {
        result,
        changed: !changed_ids.is_empty(),
    })
}

fn protect_assigned_key(
    collection: &str,
    field: &str,
    assigned: &std::collections::HashMap<String, Value>,
    current: &Value,
) -> Result<(), LiteError> {
    let Some(proposed) = assigned.get(field) else {
        return Ok(());
    };
    let existing = current.get(field).ok_or_else(|| LiteError::Corrupted {
        detail: format!("native row in '{collection}' omits declared primary-key column '{field}'"),
    })?;
    if field == "id" {
        return protect_primary_key(collection, field, proposed, existing);
    }
    if declared_key_identity(collection, field, proposed)?
        != declared_key_identity(collection, field, existing)?
    {
        return Err(LiteError::BadRequest {
            detail: format!("primary-key column '{field}' in '{collection}' cannot change"),
        });
    }
    Ok(())
}

fn declared_primary_key(
    collection: &str,
    metadata: Option<&crate::nodedb::CollectionMeta>,
) -> Result<Option<String>, LiteError> {
    let Some(metadata) = metadata else {
        return Ok(None);
    };
    if let Some(json) = metadata.descriptor_json.as_deref() {
        let descriptor: nodedb_types::sync::wire::CollectionDescriptor =
            sonic_rs::from_str(json).map_err(|error| LiteError::Corrupted {
                detail: format!("collection descriptor for '{collection}' is invalid: {error}"),
            })?;
        // A native document write keys a row by one column.
        match descriptor.declared_primary_key.as_slice() {
            [] => {}
            [key] => return Ok(Some(key.clone())),
            keys => {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "native collection '{collection}' declares a composite PRIMARY KEY ({}); \
                         a native document write keys a row by one column",
                        keys.join(", ")
                    ),
                });
            }
        }
        if let nodedb_types::collection::CollectionType::Document(
            nodedb_types::columnar::DocumentMode::Strict(schema),
        ) = descriptor.collection_type
        {
            return schema_primary_key(collection, &schema);
        }
    }
    if metadata.collection_type == "document_strict"
        && let Some(json) = metadata.config_json.as_deref()
    {
        let schema: nodedb_types::columnar::StrictSchema =
            sonic_rs::from_str(json).map_err(|error| LiteError::Corrupted {
                detail: format!("native strict schema for '{collection}' is invalid: {error}"),
            })?;
        return schema_primary_key(collection, &schema);
    }
    Ok(None)
}

fn schema_primary_key(
    collection: &str,
    schema: &nodedb_types::columnar::StrictSchema,
) -> Result<Option<String>, LiteError> {
    let keys: Vec<_> = schema
        .columns
        .iter()
        .filter(|column| column.primary_key)
        .collect();
    match keys.as_slice() {
        [] => Ok(None),
        [column] => Ok(Some(column.name.clone())),
        _ => Err(LiteError::BadRequest {
            detail: format!(
                "native collection '{collection}' requires an explicit declared document primary-key field"
            ),
        }),
    }
}

fn declared_key_identity(
    collection: &str,
    field: &str,
    value: &Value,
) -> Result<String, LiteError> {
    match value {
        Value::String(_)
        | Value::Integer(_)
        | Value::Float(_)
        | Value::Bool(_)
        | Value::Uuid(_) => Ok(crate::query::value_utils::value_to_string(value)),
        Value::Decimal(value) => Ok(crate::query::coerce::sql_value_to_string(
            &nodedb_sql::types::SqlValue::Decimal(*value),
        )),
        Value::DateTime(value) => Ok(crate::query::coerce::sql_value_to_string(
            &nodedb_sql::types::SqlValue::Timestamptz(*value),
        )),
        Value::NaiveDateTime(value) => Ok(crate::query::coerce::sql_value_to_string(
            &nodedb_sql::types::SqlValue::Timestamp(*value),
        )),
        Value::Null => Err(LiteError::BadRequest {
            detail: format!(
                "declared primary-key column '{field}' in '{collection}' cannot be NULL"
            ),
        }),
        _ => Err(LiteError::BadRequest {
            detail: format!(
                "declared primary-key column '{field}' in '{collection}' has no native scalar document identity; supply a scalar key"
            ),
        }),
    }
}

#[cfg(test)]
#[path = "native_identity_tests.rs"]
mod identity_tests;
