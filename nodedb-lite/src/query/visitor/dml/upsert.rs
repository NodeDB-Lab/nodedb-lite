// SPDX-License-Identifier: Apache-2.0
//! UPSERT preserves planner routing and conflict assignments.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{UpsertValidTime, ValidTimeChange};
use nodedb_sql::UpsertVisitArgs;
use nodedb_sql::types::{SqlValue, ValidInterval, ValidIntervalAssign, WriteRoute};
use nodedb_sql::types_expr::SqlExpr;
use nodedb_types::columnar::ColumnDef;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::assignments::{
    convert_typed_assignments, resolve_updates_with_excluded, row_object,
};
use crate::query::coerce::coerce_sql_value;
use crate::query::document_ops::row_valid_time;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::query::visitor::adapter::LiteFut;
use crate::storage::engine::StorageEngine;

pub(in crate::query::visitor) fn lower_upsert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    args: UpsertVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let returning = args.returning.cloned();
    let collection = args.collection.to_string();
    // A columnar row reads valid time from its own cells. A document row
    // carries its interval beside the row, since its body never holds one.
    let route = args.route;
    let (rows, assignments, valid_times) = match route {
        WriteRoute::ColumnarFamily => (
            nodedb_sql::valid_time::rows_with_valid_time(
                args.collection,
                args.rows,
                args.valid_time,
            )?
            .into_owned(),
            nodedb_sql::valid_time::assignments_with_valid_time(
                args.on_conflict_updates,
                &args.on_conflict_valid_time,
            )
            .into_owned(),
            Vec::new(),
        ),
        WriteRoute::Document => (
            args.rows.to_vec(),
            args.on_conflict_updates.to_vec(),
            document_valid_times(
                args.collection,
                args.rows.len(),
                args.valid_time,
                args.on_conflict_valid_time,
            )?,
        ),
    };
    let primary_key = args.primary_key.unwrap_or("id").to_string();
    Ok(Box::pin(async move {
        let columns = match route {
            #[cfg(feature = "columnar")]
            WriteRoute::ColumnarFamily => engine
                .columnar
                .schema(&collection)?
                .map(|schema| schema.columns),
            #[cfg(not(feature = "columnar"))]
            WriteRoute::ColumnarFamily => None,
            WriteRoute::Document => engine
                .strict
                .schema(&collection)
                .map(|schema| schema.columns),
        }
        .unwrap_or_default();
        let rows = rows
            .iter()
            .map(|row| {
                row.iter()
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
                    .collect::<Result<Vec<_>, LiteError>>()
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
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
            #[cfg(feature = "columnar")]
            WriteRoute::ColumnarFamily => {
                columnar_upsert(
                    engine,
                    permit,
                    &collection,
                    &rows,
                    &assignments,
                    &primary_key,
                    returning.as_ref(),
                )
                .await
            }
            #[cfg(not(feature = "columnar"))]
            WriteRoute::ColumnarFamily => Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            }),
            WriteRoute::Document => {
                let updates = convert_typed_assignments(&assignments, &columns)?;
                let mut mutations = Vec::with_capacity(rows.len());
                for (row, valid_time) in rows.iter().zip(valid_times) {
                    check_primary_key_assignment(row, &assignments, &primary_key, &columns)?;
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
                    let id = crate::query::document_ops::unit::DocumentTarget::Row;
                    mutations.push(DocumentMutation::Upsert {
                        id,
                        body: super::rows::row_to_msgpack(incoming)?,
                        on_conflict_updates: updates.clone(),
                        valid_time,
                    });
                }
                unit::execute_admitted(
                    engine,
                    permit,
                    &collection,
                    mutations,
                    DocumentWriteOptions::sql("UPSERT", returning.as_ref()),
                )
                .await
            }
        }
    }))
}

/// The valid time of each of the `rows` rows of a document UPSERT into
/// `collection`: the row's own interval and the `DO UPDATE SET` change.
fn document_valid_times(
    collection: &str,
    rows: usize,
    valid_time: &[Option<ValidInterval>],
    on_conflict: ValidIntervalAssign,
) -> Result<Vec<UpsertValidTime>, LiteError> {
    let on_conflict = ValidTimeChange {
        from_ms: on_conflict.from_ms,
        until_ms: on_conflict.until_ms,
    };
    (0..rows)
        .map(|index| {
            let interval = row_valid_time::row_entry(collection, valid_time, rows, index)?;
            Ok(UpsertValidTime {
                row: row_valid_time::plan_bounds(collection, interval)?,
                on_conflict,
            })
        })
        .collect()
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

#[cfg(feature = "columnar")]
async fn columnar_upsert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    assignments: &[(String, SqlExpr)],
    primary_key: &str,
    returning: Option<&nodedb_sql::types::ResolvedReturning>,
) -> Result<QueryResult, LiteError> {
    crate::nodedb::check_write_pressure(
        &engine.governor,
        &[nodedb_mem::EngineId::Columnar],
        "UPSERT",
    )?;
    let mut write =
        crate::query::txn::columnar::ColumnarWrite::begin(engine, permit, collection).await?;
    let schema = write.schema().clone();
    for row in rows {
        check_primary_key_assignment(row, assignments, primary_key, &schema.columns)?;
    }
    for (field, _) in assignments {
        if !schema.columns.iter().any(|column| column.name == *field) {
            return Err(LiteError::BadRequest {
                detail: format!("columnar collection '{collection}' has no column '{field}'"),
            });
        }
    }
    let updates = convert_typed_assignments(assignments, &schema.columns)?;
    let identity = crate::query::columnar_identity::IdentityPolicy::load(
        engine.storage.as_ref(),
        collection,
        &schema,
    )
    .await?;
    let materializer = unit::DeclaredRowMaterializer::new(engine, &schema.columns)?;
    let incoming = rows
        .iter()
        .map(|row| {
            let fields = row
                .iter()
                .map(|(name, value)| {
                    Ok((
                        name.clone(),
                        crate::query::filter_convert::sql_value_to_value(value)?,
                    ))
                })
                .collect::<Result<HashMap<_, _>, LiteError>>()?;
            let mut values = materializer.insert_base(fields)?;
            identity.materialize(&mut values);
            Ok(values)
        })
        .collect::<Result<Vec<_>, LiteError>>()?;

    let row_policies =
        crate::query::document_ops::policy::RowWritePolicies::compile(engine, collection)?;
    let mark = write.mark();
    let mut observed = Vec::with_capacity(incoming.len());
    let values = write
        .prepared()
        .upsert_fresh_batch_with(
            engine.storage.as_ref(),
            collection,
            &incoming,
            permit.ordinal_admission(),
            |_, incoming, stamp| {
                let crs = engine.crs_context();
                let mut values = incoming.to_vec();
                super::columnar::stamp_row(&schema, &mut values, stamp)?;
                let after = materializer.finish_generated(values, &crs)?;
                row_policies.admit_write(None, &row_object(&schema.columns, &after), &crs)?;
                Ok(after)
            },
            |_, incoming, stored, stamp| {
                let crs = engine.crs_context();
                observed.push(stored.map(<[nodedb_types::Value]>::to_vec));
                let after = match stored.filter(|_| !updates.is_empty()) {
                    None => incoming.to_vec(),
                    Some(stored) => {
                        let mut resolved = resolve_updates_with_excluded(
                            &updates,
                            &row_object(&schema.columns, stored),
                            &row_object(&schema.columns, incoming),
                            &crs,
                        )?;
                        if let Some(index) = schema.ts_system_idx() {
                            resolved.insert(
                                schema.columns[index].name.clone(),
                                nodedb_types::Value::Integer(stamp),
                            );
                        }
                        materializer.update(stored, resolved, &crs)?
                    }
                };
                let prior = stored.map(|s| row_object(&schema.columns, s));
                row_policies.admit_write(
                    prior.as_ref(),
                    &row_object(&schema.columns, &after),
                    &crs,
                )?;
                Ok(after)
            },
        )
        .await?;
    // Each resolved row read the image it replaces. The rows' R-tree
    // entries and vector nodes move in the rows' batch.
    let priors = crate::query::columnar_ops::writes::observed_priors(
        collection,
        write.prepared().effects().get(mark..).unwrap_or_default(),
        observed,
    )?;
    write
        .stage_effects(engine, collection, mark, &priors)
        .await?;
    super::columnar::finish(
        engine,
        permit,
        super::columnar::ColumnarFinish {
            collection,
            write,
            written: &values,
            removed: &[],
            returning,
            command: "UPSERT",
        },
    )
    .await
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

#[cfg(test)]
mod tests {
    use crate::query::document_ops::sets::fetch_document_value_pub;
    use crate::query::engine::test_engine;
    use nodedb_types::Value;

    #[tokio::test]
    async fn mixed_upsert_resolves_excluded_against_each_actual_preimage() {
        let engine = test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION inventory")
            .await
            .expect("collection");
        engine
            .execute_sql("INSERT INTO inventory (id, n) VALUES ('a', 3)")
            .await
            .expect("seed");
        let result = engine.execute_sql(
            "INSERT INTO inventory (id, n) VALUES ('a', 4), ('b', 8), ('a', 2) ON CONFLICT (id) DO UPDATE SET n = n + EXCLUDED.n"
        ).await.expect("mixed upsert");
        assert_eq!(result.rows_affected, 3);
        assert_eq!(
            fetch_document_value_pub(&engine, "inventory", "a")
                .await
                .expect("a")
                .get("n"),
            Some(&Value::Integer(9))
        );
        assert_eq!(
            fetch_document_value_pub(&engine, "inventory", "b")
                .await
                .expect("b")
                .get("n"),
            Some(&Value::Integer(8))
        );
    }

    #[tokio::test]
    async fn late_upsert_expression_error_keeps_earlier_rows_unchanged() {
        let engine = test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION inventory")
            .await
            .expect("collection");
        engine
            .execute_sql("INSERT INTO inventory (id, n) VALUES ('a', 3), ('b', 5)")
            .await
            .expect("seed");
        let result = engine.execute_sql(
            "INSERT INTO inventory (id, n) VALUES ('a', 4), ('b', 0) ON CONFLICT (id) DO UPDATE SET n = n / EXCLUDED.n"
        ).await;
        assert!(result.is_err(), "the second row divides by zero");
        assert_eq!(
            fetch_document_value_pub(&engine, "inventory", "a")
                .await
                .expect("a")
                .get("n"),
            Some(&Value::Integer(3))
        );
        assert_eq!(
            fetch_document_value_pub(&engine, "inventory", "b")
                .await
                .expect("b")
                .get("n"),
            Some(&Value::Integer(5))
        );
    }
}
