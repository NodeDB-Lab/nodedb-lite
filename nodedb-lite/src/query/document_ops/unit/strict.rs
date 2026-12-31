// SPDX-License-Identifier: Apache-2.0

//! Strict statement staging through the shared owned source receipt.

use std::sync::Arc;

use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictPutMode, public_row};
use crate::error::LiteError;
use crate::query::assignments::{resolve_updates, resolve_updates_with_excluded};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::policy::{DocumentWritePolicy, RowWritePolicies};
use super::super::returning::prepare_result_ordered;
use super::materialize::{StrictMaterializer, decode_fields};
use super::request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};
use super::strict_commit::{StrictCommitLocks, StrictVectorWrites, commit_strict_unit};

pub(super) async fn execute<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    mutations: Vec<DocumentMutation>,
    options: DocumentWriteOptions<'_>,
    policy: DocumentWritePolicy,
    row_policies: RowWritePolicies,
) -> Result<QueryResult, LiteError> {
    if let Some(block) = engine.txn_blocks.block_for(permit) {
        return super::strict_block::stage(
            engine,
            permit,
            &block,
            collection,
            super::strict_block::StrictStatement {
                mutations,
                options,
                policy,
                row_policies,
            },
        )
        .await;
    }
    let locks = StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Rows).await?;
    let mut source = PreparedStrictUnit::begin(
        Arc::clone(&engine.strict),
        permit.ordinal_admission(),
        collection,
    )?;
    let projected = apply(engine, &mut source, mutations, &policy, &row_policies).await?;
    let result = statement_result(engine, source.schema(), &projected, options)?;
    commit_strict_unit(
        engine,
        permit,
        collection,
        source,
        locks,
        StrictVectorWrites::Rows,
    )
    .await?;
    Ok(result)
}

/// Stage `mutations` into `source`, row by row. Returns the image of each
/// changed row, for the statement's result.
///
/// A row an earlier write of `source` touched reads its candidate tuple.
pub(super) async fn apply<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    source: &mut PreparedStrictUnit<S>,
    mutations: Vec<DocumentMutation>,
    policy: &DocumentWritePolicy,
    row_policies: &RowWritePolicies,
) -> Result<Vec<nodedb_types::Value>, LiteError> {
    let schema = source.schema().clone();
    let materializer = StrictMaterializer::new(engine, source.collection(), &schema)?;
    refuse_generated_assignments(&materializer, &mutations)?;
    let crs = engine.crs_context();
    let mut projected = Vec::new();
    for mutation in mutations {
        let target = mutation.target().clone();
        let change = match mutation {
            DocumentMutation::Delete { .. } => {
                source.delete(&materializer.key(&target, source)?).await?
            }
            DocumentMutation::Update { updates, .. } => {
                let Some(previous) = source.read(&materializer.key(&target, source)?).await? else {
                    continue;
                };
                let assigned = resolve_updates(&updates, &public_row(&schema, &previous), &crs)?;
                let values = materializer.update(&previous, assigned, &crs)?;
                source.put(&values, StrictPutMode::Update).await?
            }
            DocumentMutation::Upsert {
                body,
                on_conflict_updates,
                ..
            } => {
                let fields = decode_fields(&body)?;
                let excluded = materializer.insert(&target, fields.clone(), &crs)?;
                let key = source.key_from_row(&excluded)?;
                let previous = source.read(&key).await?;
                let values = if let Some(previous) = previous {
                    let assigned = if on_conflict_updates.is_empty() {
                        fields
                    } else {
                        resolve_updates_with_excluded(
                            &on_conflict_updates,
                            &public_row(&schema, &previous),
                            &public_row(&schema, &excluded),
                            &crs,
                        )?
                    };
                    materializer.update(&previous, assigned, &crs)?
                } else {
                    excluded
                };
                source.put(&values, StrictPutMode::Replace).await?
            }
            DocumentMutation::Put { body, .. } => {
                let values = materializer.insert(&target, decode_fields(&body)?, &crs)?;
                source.put(&values, StrictPutMode::Replace).await?
            }
            DocumentMutation::Insert {
                body, if_absent, ..
            } => {
                let fields = decode_fields(&body)?;
                materializer.refuse_supplied_generated(fields.keys().map(String::as_str))?;
                if if_absent
                    && !matches!(&target, DocumentTarget::Row)
                    && (matches!(&target, DocumentTarget::StrictKey(_))
                        || schema
                            .columns
                            .iter()
                            .filter(|column| column.primary_key)
                            .count()
                            == 1)
                {
                    let key = materializer.key(&target, source)?;
                    if source.read(&key).await?.is_some() {
                        continue;
                    }
                }
                let values = materializer.insert(&target, fields, &crs)?;
                if if_absent && source.read(&source.key_from_row(&values)?).await?.is_some() {
                    continue;
                }
                source
                    .put(&values, StrictPutMode::Insert { if_absent })
                    .await?
            }
        };
        if let Some(change) = change {
            match (&change.before, &change.after) {
                (before, Some(after)) => {
                    if let Some(prev) = before {
                        policy.admit(prev, &crs)?;
                    }
                    policy.admit(after, &crs)?;
                    row_policies.admit_write(before.as_ref(), after, &crs)?;
                    projected.push(after.clone());
                }
                (Some(before), None) => {
                    policy.admit(before, &crs)?;
                    projected.push(before.clone());
                }
                (None, None) => {}
            }
        }
    }
    Ok(projected)
}

/// Refuse any strict mutation in `mutations` whose assignment list targets a
/// generated column, even when no row matches.
fn refuse_generated_assignments<S: StorageEngine>(
    materializer: &StrictMaterializer<S>,
    mutations: &[DocumentMutation],
) -> Result<(), LiteError> {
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
        materializer.refuse_assigned_generated(updates.iter().map(|(name, _)| name.as_str()))?;
    }
    Ok(())
}

/// The result of a strict statement that changed the rows `projected`.
pub(super) fn statement_result<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    schema: &nodedb_types::columnar::StrictSchema,
    projected: &[nodedb_types::Value],
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    let crs = engine.crs_context();
    let affected = u64::try_from(projected.len()).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: "strict mutation count exceeds u64".into(),
    })?;
    let public_columns = schema
        .columns
        .iter()
        .filter(|column| {
            !nodedb_types::columnar::schema::is_reserved_bitemporal_column(&column.name)
        })
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    prepare_result_ordered(engine, projected, options, affected, &crs, &public_columns)
}
