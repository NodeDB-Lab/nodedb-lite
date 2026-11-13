// SPDX-License-Identifier: Apache-2.0
//! Private statement preparation and owned source publication.

use super::common::{apply_patch, decode_payload, doc_id_for, index_key};
use super::metadata::RowMetadata;
use super::row::{exact_vector, prepare_row, protect_key, resolve_targets, take_vector};
use super::write::DirectWriteArgs;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::vector::prepared_source::{PreparedVectorSource, VectorSourceMutation};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::policy::DocumentWritePolicy;
use crate::query::document_ops::returning::prepare_result_ordered;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::{UpdateValue, VectorDirectWriteIntent, VectorWriteTargets};
use nodedb_types::{Value, result::QueryResult};
use std::collections::{BTreeMap, HashMap};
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

pub(crate) async fn execute<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    field: &str,
    statement: VectorStatement,
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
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
    let mut primary = metadata.primary.clone().or_else(|| {
        engine
            .vector_state
            .per_index_config
            .lock_or_recover()
            .get(&key)
            .cloned()
    });
    let crs = engine.crs_context();
    let mut mutations = Vec::new();
    let mut projected = Vec::new();
    let mut command = options.command;
    let mut write_verb: Option<&'static str> = None;
    let mut outbound_rows = Vec::new();
    let gate = engine
        .sync_gate
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let truncate = matches!(&statement, VectorStatement::Truncate);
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
                    let old = exact_vector(&vectors, collection, &id)?;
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
                protect_key(&metadata, collection, &id, previous, &fields)?;
                let candidate = prepare_row(
                    engine,
                    &mut history,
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
            let targets = resolve_targets(
                &metadata, &rows, &vectors, collection, field, &targets, &crs,
            )?;
            for id in targets {
                let Some(previous) = rows.get(&id) else {
                    continue;
                };
                let old = exact_vector(&vectors, collection, &id)?;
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
                protect_key(&metadata, collection, &id, Some(previous), &fields)?;
                let next = take_vector(&mut fields, field, collection)?;
                let candidate = prepare_row(
                    engine,
                    &mut history,
                    collection,
                    &id,
                    field,
                    next.len(),
                    fields,
                )?;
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
                    resolve_targets(&metadata, &rows, &vectors, collection, field, targets, &crs)?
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
                    exact_vector(&vectors, collection, &id)?,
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
                for (id, vector) in &vectors {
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
    if projected.is_empty() && mutations.is_empty() && !truncate {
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
