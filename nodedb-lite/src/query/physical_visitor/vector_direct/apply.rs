// SPDX-License-Identifier: Apache-2.0
//! The row and vector changes of one vector-primary statement.
//!
//! A statement outside a block and a statement inside one apply the same
//! rules. Each passes its native candidate, its current rows and its current
//! vectors. The caller then commits the changes or stages them in its block.

use super::common::{apply_patch, decode_payload, doc_id_for};
use super::metadata::RowMetadata;
use super::row::{exact_vector, prepare_row, protect_key, resolve_targets, take_vector};
use super::statement::VectorStatement;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::vector::prepared_source::VectorSourceMutation;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::policy::DocumentWritePolicy;
use crate::query::document_ops::returning::prepare_result_ordered;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::VectorDirectWriteIntent;
use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_types::{Value, result::QueryResult};
use std::collections::{BTreeMap, HashMap};

/// The collection, field and rules one statement writes under.
pub(super) struct Target<'a> {
    pub(super) collection: &'a str,
    pub(super) field: &'a str,
    pub(super) metadata: &'a RowMetadata,
    pub(super) policy: &'a DocumentWritePolicy,
}

/// The current state one statement reads and changes.
pub(super) struct Current<'a> {
    /// Every current row of the collection, by document id.
    pub(super) rows: &'a mut BTreeMap<String, loro::LoroValue>,
    /// Every current vector of the index, by document id.
    pub(super) vectors: &'a mut BTreeMap<String, Vec<f32>>,
    /// The index config, once known.
    pub(super) primary: Option<VectorPrimaryConfig>,
}

/// What one statement changed.
pub(super) struct Applied {
    /// The statement's reply.
    pub(super) result: QueryResult,
    /// The vector changes, in order.
    pub(super) mutations: Vec<VectorSourceMutation>,
    /// Whether the statement touched a row.
    pub(super) touched: bool,
    /// Each changed row for the outbound queue: id, vector, public row.
    pub(super) outbound_rows: Vec<(String, Option<Vec<f32>>, Value)>,
    /// The index config after the statement.
    pub(super) primary: Option<VectorPrimaryConfig>,
}

/// Apply `statement` to `current`, staging each row change in `history`.
pub(super) fn apply<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    history: &mut HistoryWrite,
    target: Target<'_>,
    current: Current<'_>,
    statement: VectorStatement,
    options: DocumentWriteOptions<'_>,
) -> Result<Applied, LiteError> {
    let Target {
        collection,
        field,
        metadata,
        policy,
    } = target;
    let Current {
        rows,
        vectors,
        mut primary,
    } = current;
    let crs = engine.crs_context();
    let mut mutations = Vec::new();
    let mut projected = Vec::new();
    let mut command = options.command;
    let mut write_verb: Option<&'static str> = None;
    let mut outbound_rows = Vec::new();
    match statement {
        VectorStatement::Write(writes) => {
            for args in writes {
                if args.collection != collection || args.field != field {
                    return Err(LiteError::BadRequest {
                        detail: "vector statement crosses collection or field boundaries".into(),
                    });
                }
                let id = doc_id_for(&args.pk_bytes, args.surrogate)?;
                let previous = rows.get(&id);
                if previous.is_some()
                    && matches!(args.intent, VectorDirectWriteIntent::InsertIfAbsent)
                {
                    continue;
                }
                if previous.is_some() && matches!(args.intent, VectorDirectWriteIntent::Insert) {
                    return Err(LiteError::UniqueViolation {
                        collection: collection.into(),
                        detail: format!("key '{id}' already exists"),
                    });
                }
                let mut incoming = decode_payload(&args.payload)?;
                incoming.insert(field.into(), Value::Vector(args.vector.clone().into()));
                let verb = if args.on_conflict_updates.is_empty() {
                    options.command
                } else if previous.is_some() {
                    "UPDATE"
                } else {
                    "INSERT"
                };
                write_verb = Some(match write_verb {
                    None => verb,
                    Some(previous) if previous == verb => previous,
                    Some(_) => "INSERT",
                });
                command = write_verb.unwrap_or(options.command);
                let mut fields = if let Some(previous) =
                    previous.filter(|_| !args.on_conflict_updates.is_empty())
                {
                    let old = exact_vector(vectors, collection, &id)?;
                    let Value::Object(mut fields) =
                        metadata.public_row(&id, previous, field, old)?
                    else {
                        return Err(LiteError::Corrupted {
                            detail: format!(
                                "vector-primary row '{collection}/{id}' is not an object"
                            ),
                        });
                    };
                    apply_patch(&mut fields, &args.on_conflict_updates, &incoming, &crs)?;
                    fields
                } else {
                    incoming
                };
                let vector = take_vector(&mut fields, field, collection)?;
                if primary.is_none() {
                    primary = Some(nodedb_types::collection_config::VectorPrimaryConfig {
                        vector_field: field.into(),
                        dim: u32::try_from(vector.len()).map_err(|_| LiteError::BadRequest {
                            detail: "vector dimension exceeds u32".into(),
                        })?,
                        quantization: args.quantization,
                        storage_dtype: args.storage_dtype,
                        ..Default::default()
                    });
                }
                protect_key(metadata, collection, &id, previous, &fields)?;
                let candidate = prepare_row(
                    engine,
                    history,
                    collection,
                    &id,
                    field,
                    vector.len(),
                    fields,
                )?;
                let row = metadata.public_row(&id, &candidate, field, &vector)?;
                policy.admit(&row, &crs)?;
                rows.insert(id.clone(), candidate);
                vectors.insert(id.clone(), vector.clone());
                outbound_rows.push((id.clone(), Some(vector.clone()), row.clone()));
                mutations.push(VectorSourceMutation::Upsert {
                    document_id: id,
                    vector,
                    ordinal: history.ordinal(),
                });
                projected.push(row);
            }
        }
        VectorStatement::Update {
            targets,
            vector,
            patch,
        } => {
            let targets =
                resolve_targets(metadata, rows, vectors, collection, field, &targets, &crs)?;
            for id in targets {
                let Some(previous) = rows.get(&id) else {
                    continue;
                };
                let old = exact_vector(vectors, collection, &id)?;
                let Value::Object(mut fields) = metadata.public_row(&id, previous, field, old)?
                else {
                    return Err(LiteError::Corrupted {
                        detail: format!("vector-primary row '{collection}/{id}' is not an object"),
                    });
                };
                apply_patch(&mut fields, &patch, &HashMap::new(), &crs)?;
                if let Some(vector) = &vector {
                    fields.insert(field.into(), Value::Vector(vector.clone().into()));
                }
                protect_key(metadata, collection, &id, Some(previous), &fields)?;
                let next = take_vector(&mut fields, field, collection)?;
                let candidate =
                    prepare_row(engine, history, collection, &id, field, next.len(), fields)?;
                let row = metadata.public_row(&id, &candidate, field, &next)?;
                policy.admit(&row, &crs)?;
                rows.insert(id.clone(), candidate);
                if old != next {
                    outbound_rows.push((id.clone(), Some(next.clone()), row.clone()));
                    mutations.push(VectorSourceMutation::Upsert {
                        document_id: id.clone(),
                        vector: next.clone(),
                        ordinal: history.ordinal(),
                    });
                }
                vectors.insert(id, next);
                projected.push(row);
            }
        }
        statement @ (VectorStatement::Delete(_) | VectorStatement::Truncate) => {
            let targets = match &statement {
                VectorStatement::Delete(targets) => {
                    resolve_targets(metadata, rows, vectors, collection, field, targets, &crs)?
                }
                VectorStatement::Truncate => rows.keys().cloned().collect(),
                _ => Vec::new(),
            };
            for id in targets {
                let Some(previous) = rows.get(&id) else {
                    continue;
                };
                let row = metadata.public_row(
                    &id,
                    previous,
                    field,
                    exact_vector(vectors, collection, &id)?,
                )?;
                policy.admit(&row, &crs)?;
                history.apply(
                    &mut engine.crdt.lock_or_recover(),
                    collection,
                    &[(&id, CrdtUnitWrite::Delete)],
                )?;
                rows.remove(&id);
                vectors.remove(&id);
                outbound_rows.push((id.clone(), None, row.clone()));
                mutations.push(VectorSourceMutation::Delete {
                    document_id: id,
                    ordinal: history.ordinal(),
                });
                projected.push(row);
            }
            if matches!(statement, VectorStatement::Truncate) {
                for (id, vector) in vectors.iter() {
                    outbound_rows.push((
                        id.clone(),
                        None,
                        Value::Object(HashMap::from([(
                            field.to_owned(),
                            Value::Vector(vector.clone().into()),
                        )])),
                    ));
                    mutations.push(VectorSourceMutation::Delete {
                        document_id: id.clone(),
                        ordinal: history.ordinal(),
                    });
                }
            }
        }
    }
    let affected = if options.command == "TRUNCATE" {
        0
    } else {
        u64::try_from(projected.len()).map_err(|_| LiteError::ProgramLimitExceeded {
            detail: "vector statement row count exceeds u64".into(),
        })?
    };
    let options = DocumentWriteOptions { command, ..options };
    let result = prepare_result_ordered(
        engine,
        &projected,
        options,
        affected,
        &crs,
        &metadata.columns,
    )?;
    drop(crs);
    Ok(Applied {
        result,
        touched: !projected.is_empty(),
        mutations,
        outbound_rows,
        primary,
    })
}
