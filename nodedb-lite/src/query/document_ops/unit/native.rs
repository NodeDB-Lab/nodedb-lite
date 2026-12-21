// SPDX-License-Identifier: Apache-2.0

//! Private native document mutations for one collection statement.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::{Value, result::QueryResult};

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::assignments::{resolve_updates, resolve_updates_with_excluded};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use nodedb_physical::physical_plan::{UpdateValue, ValidTimeChange};

use super::super::field_rules::{
    FieldScope, SchemalessFieldRules, apply_field_rules, new_inferred_names,
};
use super::super::history_writes::HistoryWrite;
use super::super::policy::{DocumentWritePolicy, native_public_row};
use super::super::returning::prepare_result;
use super::super::row_valid_time::RowValidTimes;
use super::materialize::decode_fields;
use super::native_identity::{declared_key_identity, declared_primary_key, protect_assigned_key};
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
            inferred_fields,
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
        if !staged.inferred.is_empty() {
            inferred_fields
                .entry(collection.to_owned())
                .or_default()
                .extend(staged.inferred);
        }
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
            .record_rows_with_inferred(engine, collection, valid_times.intervals(), staged.inferred)
            .await?;
    }
    Ok(staged.result)
}

/// The identity and field rules of one native collection.
struct NativeTarget<'c> {
    collection: &'c str,
    declared_crdt: bool,
    declared: Option<String>,
    rules: Arc<SchemalessFieldRules>,
}

impl<'c> NativeTarget<'c> {
    async fn resolve<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &'c str,
    ) -> Result<Self, LiteError> {
        let generation = engine.field_rules_generation()?;
        let metadata = super::super::field_rules::read_meta(&*engine.storage, collection).await?;
        let declared_crdt = metadata.as_ref().is_some_and(|meta| meta.crdt);
        let declared = declared_primary_key(collection, metadata.as_ref())?;
        let rules = engine.field_rules_of(collection, generation, metadata.as_ref())?;
        Ok(Self {
            collection,
            declared_crdt,
            declared,
            rules,
        })
    }
}

/// The outcome of staging one statement's rows.
struct Staged {
    result: QueryResult,
    /// Whether any row changed.
    changed: bool,
    /// Newly inferred `'any'` fields seen on staged writes.
    inferred: Vec<String>,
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
        declared,
        rules,
    } = target;
    let (collection, declared_crdt, declared) = (*collection, *declared_crdt, declared.as_deref());
    let primary_key = declared.unwrap_or(crate::query::document_rows::ID_COLUMN);
    let rules = rules.as_ref();
    refuse_generated_assignments(rules, &mutations)?;
    let mut projected = Vec::new();
    let mut changed_ids = Vec::new();
    let mut inferred = std::collections::BTreeSet::new();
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
                if let Some(key) = declared {
                    let value = fields.get(key).ok_or_else(|| LiteError::BadRequest {
                        detail: format!("row for '{collection}' omits declared primary-key column '{key}'; supply its materialized value"),
                    })?;
                    declared_key_identity(collection, key, value)?
                } else {
                    crate::query::visitor::dml::rows::extract_id(fields)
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
                apply_field_rules(
                    rules,
                    None,
                    row_fields
                        .take()
                        .map(Ok)
                        .unwrap_or_else(|| decode_fields(&body))?,
                    FieldScope::Document,
                    &crs,
                )?,
                true,
                valid_time,
            ),
            DocumentMutation::Insert {
                body,
                if_absent,
                valid_time,
                ..
            } => {
                let incoming = row_fields
                    .take()
                    .map(Ok)
                    .unwrap_or_else(|| decode_fields(&body))?;
                if previous.is_some() {
                    // A supplied generated column refuses the row before its key does.
                    rules.refuse_supplied_generated(incoming.keys().map(String::as_str))?;
                    if if_absent {
                        continue;
                    }
                    return Err(LiteError::UniqueViolation {
                        collection: collection.to_owned(),
                        detail: format!("duplicate document identity '{id}'"),
                    });
                }
                (
                    apply_field_rules(rules, None, incoming, FieldScope::Document, &crs)?,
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
                if let Some(value) = incoming.get(primary_key) {
                    let proposed = declared_key_identity(collection, primary_key, value)?;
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
                        // The body merges onto the stored row, so a generated
                        // column or typeguard reads the stored fields the body omits.
                        let current = if (rules.has_generated() || rules.has_type_guards())
                            && !declared_crdt
                        {
                            Some(native_public_row(&id, previous, primary_key)?)
                        } else {
                            None
                        };
                        let prepared = apply_field_rules(
                            rules,
                            current.as_ref().and_then(object_fields),
                            incoming,
                            FieldScope::Document,
                            &crs,
                        )?;
                        (prepared, declared_crdt, valid_change)
                    } else {
                        // The conflict branch stores no body field, but a body
                        // that names a generated column is refused.
                        rules.refuse_supplied_generated(incoming.keys().map(String::as_str))?;
                        incoming
                            .entry(primary_key.to_owned())
                            .or_insert_with(|| Value::String(id.clone()));
                        let current = native_public_row(&id, previous, primary_key)?;
                        let mut resolved = resolve_updates_with_excluded(
                            &on_conflict_updates,
                            &current,
                            &Value::Object(incoming),
                            &crs,
                        )?;
                        resolved.remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD);
                        protect_assigned_key(
                            collection,
                            primary_key,
                            declared.is_some(),
                            &resolved,
                            &current,
                        )?;
                        let names = assigned_names(rules, &on_conflict_updates);
                        let prepared = apply_field_rules(
                            rules,
                            object_fields(&current),
                            resolved,
                            FieldScope::Assigned(&names),
                            &crs,
                        )?;
                        (prepared, false, valid_change)
                    }
                } else {
                    // An absent key stores the row's interval, or all time.
                    let valid_change = valid_time
                        .row
                        .map(ValidTimeChange::replace_with)
                        .unwrap_or_default();
                    let prepared =
                        apply_field_rules(rules, None, incoming, FieldScope::Document, &crs)?;
                    (prepared, true, valid_change)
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
                let current = native_public_row(&id, previous, primary_key)?;
                let mut resolved = resolve_updates(&updates, &current, &crs)?;
                resolved.remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD);
                protect_assigned_key(
                    collection,
                    primary_key,
                    declared.is_some(),
                    &resolved,
                    &current,
                )?;
                let names = assigned_names(rules, &updates);
                let prepared = apply_field_rules(
                    rules,
                    object_fields(&current),
                    resolved,
                    FieldScope::Assigned(&names),
                    &crs,
                )?;
                (prepared, false, valid_time)
            }
            DocumentMutation::Delete { .. } => {
                let Some(previous) = previous else {
                    continue;
                };
                let row = native_public_row(&id, &previous, primary_key)?;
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
        let mut refs = crate::nodedb::convert::loro_fields(&fields)?;
        let bumped_cas = if let Some(prev) = &previous {
            let mut prev_doc = crate::nodedb::convert::loro_value_to_document(&id, prev)?;
            let cur = prev_doc
                .fields
                .remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD)
                .and_then(|v| match v {
                    Value::Integer(n) if n > 0 => Some(n as u64),
                    _ => None,
                });
            match cur {
                Some(v) => {
                    let next = v.saturating_add(1).max(1).min(i64::MAX as u64);
                    Some(crate::nodedb::convert::value_to_loro(&Value::Integer(
                        next as i64,
                    ))?)
                }
                None => None,
            }
        } else {
            None
        };
        if let Some(cas_val) = &bumped_cas {
            refs.push((
                crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD,
                cas_val.clone(),
            ));
        }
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
        let row = native_public_row(&id, &candidate, primary_key)?;
        policy.admit(&row, &crs)?;
        inferred.extend(new_inferred_names(rules, &fields));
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
        inferred: inferred.into_iter().collect(),
    })
}

/// The names an assignment list assigns. Empty when `rules` judge no field,
/// so a collection with no declared column allocates nothing.
fn assigned_names<'a>(
    rules: &SchemalessFieldRules,
    updates: &'a [(String, UpdateValue)],
) -> Vec<&'a str> {
    if rules.is_empty() {
        return Vec::new();
    }
    updates.iter().map(|(name, _)| name.as_str()).collect()
}

/// Refuse a statement that assigns a generated column, whether or not a row
/// matches it.
fn refuse_generated_assignments(
    rules: &SchemalessFieldRules,
    mutations: &[DocumentMutation],
) -> Result<(), LiteError> {
    if !rules.has_generated() {
        return Ok(());
    }
    for mutation in mutations {
        let updates = match mutation {
            DocumentMutation::Update { updates, .. } => updates,
            DocumentMutation::Upsert {
                on_conflict_updates,
                ..
            } => on_conflict_updates,
            DocumentMutation::Put { .. }
            | DocumentMutation::Insert { .. }
            | DocumentMutation::Delete { .. } => continue,
        };
        rules.refuse_assigned_generated(updates.iter().map(|(name, _)| name.as_str()))?;
    }
    Ok(())
}

/// The fields of a public row object.
fn object_fields(row: &Value) -> Option<&HashMap<String, Value>> {
    match row {
        Value::Object(fields) => Some(fields),
        _ => None,
    }
}

#[cfg(test)]
#[path = "native_identity_tests.rs"]
mod identity_tests;
