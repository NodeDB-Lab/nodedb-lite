// SPDX-License-Identifier: Apache-2.0
//! UPSERT preserves planner routing and conflict assignments.

use std::collections::HashMap;

use nodedb_sql::UpsertVisitArgs;
use nodedb_sql::types::{SqlValue, WriteRoute};
use nodedb_sql::types_expr::SqlExpr;
use nodedb_types::Namespace;
use nodedb_types::columnar::ColumnDef;
use nodedb_types::result::QueryResult;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::query::assignments::{
    coerce_to_columns, convert_typed_assignments, resolve_updates_with_excluded, row_object,
};
use crate::query::coerce::{build_row, coerce_sql_value, sql_value_to_string};
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::{index_columnar_rows, reindex_documents_at};
use crate::query::visitor::adapter::LiteFut;
use crate::storage::engine::StorageEngine;

pub(in crate::query::visitor) fn lower_upsert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    args: UpsertVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    if args.rows.len() > 1 {
        return Err(LiteError::Unsupported {
            detail:
                "multirow SQL UPSERT requires an atomic mixed insert/update batch; submit one row"
                    .into(),
        });
    }
    let collection = args.collection.to_string();
    let rows = args.rows.to_vec();
    let route = args.route;
    let assignments = args.on_conflict_updates.to_vec();
    let primary_key = args.primary_key.unwrap_or("id").to_string();
    Ok(Box::pin(async move {
        let Some(row) = rows.first() else {
            return Ok(result(0));
        };
        let columns = match route {
            WriteRoute::ColumnarFamily => engine
                .columnar
                .schema(&collection)
                .map(|schema| schema.columns),
            WriteRoute::Document => engine
                .strict
                .schema(&collection)
                .map(|schema| schema.columns),
        }
        .unwrap_or_default();
        let row = row
            .iter()
            .map(|(field, value)| {
                let value = match columns
                    .iter()
                    .find(|column| column.primary_key && column.name == *field)
                {
                    Some(column) => typed_key_literal(value, column)?,
                    None => value.clone(),
                };
                Ok((field.clone(), value))
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        let row = row.as_slice();
        let mut assignments = assignments;
        for (field, expr) in &mut assignments {
            if let SqlExpr::Literal(value) = expr
                && let Some(column) = columns
                    .iter()
                    .find(|column| column.primary_key && column.name == *field)
            {
                *value = typed_key_literal(value, column)?;
            }
        }
        match route {
            WriteRoute::ColumnarFamily => {
                columnar_upsert(engine, &collection, row, &assignments, &primary_key).await
            }
            WriteRoute::Document => {
                check_primary_key_assignment(row, &assignments, &primary_key, &columns)?;
                let updates = convert_typed_assignments(&assignments, &columns)?;
                let incoming = row
                    .iter()
                    .map(|(field, value)| {
                        let value = match columns.iter().find(|column| column.name == *field) {
                            Some(column) => coerce_sql_value(value, &column.column_type)?,
                            None => crate::query::filter_convert::sql_value_to_value(value)?,
                        };
                        Ok((field.clone(), value))
                    })
                    .collect::<Result<HashMap<_, _>, LiteError>>()?;
                let id = row
                    .iter()
                    .find(|(field, _)| field == &primary_key)
                    .map(|(_, value)| sql_value_to_string(value))
                    .unwrap_or_default();
                let meta = engine
                    .storage
                    .get(
                        Namespace::Meta,
                        format!("collection:{collection}").as_bytes(),
                    )
                    .await?;
                let declared_crdt = meta
                    .map(|bytes| {
                        sonic_rs::from_slice::<crate::nodedb::collection::CollectionMeta>(&bytes)
                            .map(|meta| meta.crdt)
                            .map_err(|error| LiteError::Serialization {
                                detail: format!(
                                    "decode collection '{collection}' metadata: {error}"
                                ),
                            })
                    })
                    .transpose()?
                    .unwrap_or(false);
                if declared_crdt {
                    if !updates.is_empty() {
                        return Err(LiteError::Unsupported {
                            detail: "ON CONFLICT assignments on a declared CRDT collection are unsupported".into(),
                        });
                    }
                    let owned: Vec<_> = incoming
                        .into_iter()
                        .map(|(field, value)| {
                            (field, crate::nodedb::convert::value_to_loro(&value))
                        })
                        .collect();
                    let fields: Vec<_> = owned
                        .iter()
                        .map(|(field, value)| (field.as_str(), value.clone()))
                        .collect();
                    let mut history = HistoryWrite::begin(engine, permit, &collection).await?;
                    {
                        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                        history.apply(
                            &mut crdt,
                            &collection,
                            &[(id.as_str(), CrdtUnitWrite::Upsert(&fields))],
                        )?;
                    }
                    history.record(engine, &collection, [id.as_str()]).await?;
                    reindex_documents_at(engine, &collection, [id.as_str()], history.ordinal())?;
                    Ok(result(1))
                } else {
                    let payload = super::rows::row_to_msgpack(incoming)?;
                    crate::query::document_ops::writes::upsert_coordinated(
                        engine,
                        Some(permit),
                        &collection,
                        &id,
                        &payload,
                        &updates,
                    )
                    .await
                }
            }
        }
    }))
}

fn check_primary_key_assignment(
    row: &[(String, SqlValue)],
    assignments: &[(String, SqlExpr)],
    primary_key: &str,
    columns: &[ColumnDef],
) -> Result<(), LiteError> {
    for (field, expr) in assignments.iter().filter(|(field, _)| field == primary_key) {
        let allowed = match expr {
            SqlExpr::Column { name, .. } => name == primary_key,
            SqlExpr::Literal(value) if !matches!(value, SqlValue::Null) => {
                let incoming = row
                    .iter()
                    .find(|(field, _)| field == primary_key)
                    .map(|(_, value)| value);
                match (
                    incoming,
                    columns.iter().find(|column| column.name == primary_key),
                ) {
                    (Some(incoming), Some(column)) => {
                        coerce_sql_value(value, &column.column_type)?
                            == coerce_sql_value(incoming, &column.column_type)?
                    }
                    (Some(incoming), None) => value == incoming,
                    (None, _) => false,
                }
            }
            _ => false,
        };
        if !allowed {
            return Err(LiteError::Unsupported {
                detail: format!("UPSERT cannot change primary key '{field}'"),
            });
        }
    }
    Ok(())
}

async fn columnar_upsert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    row: &[(String, SqlValue)],
    assignments: &[(String, SqlExpr)],
    primary_key: &str,
) -> Result<QueryResult, LiteError> {
    let schema = engine
        .columnar
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;
    check_primary_key_assignment(row, assignments, primary_key, &schema.columns)?;
    for (field, _) in assignments {
        if !schema.columns.iter().any(|column| column.name == *field) {
            return Err(LiteError::BadRequest {
                detail: format!("columnar collection '{collection}' has no column '{field}'"),
            });
        }
    }
    let updates = convert_typed_assignments(assignments, &schema.columns)?;
    let mut values = build_row(row, &schema.columns)?;
    let identity = crate::query::columnar_identity::IdentityPolicy::load(
        engine.storage.as_ref(),
        collection,
        &schema,
    )
    .await?;
    identity.materialize(&mut values);
    let values = engine
        .columnar
        .upsert_with(collection, &values, None, |stored| {
            let Some(stored) = stored.filter(|_| !updates.is_empty()) else {
                return Ok(values.clone());
            };
            let resolved = resolve_updates_with_excluded(
                &updates,
                &row_object(&schema.columns, stored),
                &row_object(&schema.columns, &values),
                &engine.crs_context(),
            )?;
            let resolved = coerce_to_columns(resolved, &schema.columns)?;
            let mut values = stored.to_vec();
            for (column, value) in schema.columns.iter().zip(&mut values) {
                if let Some(assigned) = resolved.get(&column.name) {
                    *value = assigned.clone();
                }
            }
            Ok(values)
        })
        .await?;
    index_columnar_rows(engine, collection, [values.as_slice()])?;
    #[cfg(not(target_arch = "wasm32"))]
    crate::sync::reconcile_outbound_enqueue(
        engine
            .columnar
            .enqueue_outbound(collection, &[values])
            .await,
        "columnar upsert (sql)",
        collection,
        "",
    )?;
    Ok(result(1))
}

fn result(rows_affected: u64) -> QueryResult {
    QueryResult {
        rows_affected,
        command: Some("UPSERT".into()),
        ..QueryResult::empty()
    }
}

fn typed_key_literal(value: &SqlValue, column: &ColumnDef) -> Result<SqlValue, LiteError> {
    let (mut infos, _) =
        crate::query::catalog_columns::columns_from_column_defs(std::slice::from_ref(column));
    let info = infos.first_mut().ok_or_else(|| LiteError::BadRequest {
        detail: format!("missing primary-key metadata for '{}'", column.name),
    })?;
    info.is_primary_key = false;
    Ok(nodedb_sql::planner::declared_type_coerce::coerce_write_literal(info, value.clone())?)
}
