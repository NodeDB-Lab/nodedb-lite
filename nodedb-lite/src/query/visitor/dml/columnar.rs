// SPDX-License-Identifier: Apache-2.0
//! SQL columnar candidates prepare rows and results before one source publication.

use super::direct::DirectUpdate;
use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::query::assignments::{convert_typed_assignments, resolve_updates, row_object};
use crate::query::document_ops::unit::DeclaredRowMaterializer;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::columnar::ColumnarWrite;
use crate::query::visitor::scan_post::filter_mask;
use crate::storage::engine::StorageEngine;
use nodedb_sql::types::{ResolvedReturning, SqlValue, filter::Filter};
use nodedb_types::{Value, columnar::ColumnarSchema, result::QueryResult};
use std::collections::HashMap;

pub(crate) async fn insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    args: nodedb_sql::InsertVisitArgs<'_>,
) -> Result<QueryResult, LiteError> {
    crate::nodedb::check_write_pressure(
        &engine.governor,
        &[nodedb_mem::EngineId::Columnar],
        "INSERT",
    )?;
    let mut write = ColumnarWrite::begin(engine, permit, args.collection).await?;
    let schema = write.schema().clone();
    let identity = crate::query::columnar_identity::IdentityPolicy::load(
        engine.storage.as_ref(),
        args.collection,
        &schema,
    )
    .await?;
    let materializer = DeclaredRowMaterializer::new(engine, &schema.columns)?;
    // The columnar store reads valid time from the row's own cells.
    let source_rows =
        nodedb_sql::valid_time::rows_with_valid_time(args.collection, args.rows, args.valid_time)?;
    let prepared = write.prepared();
    let stamps = prepared.reserve_fresh_stamps(permit.ordinal_admission(), source_rows.len())?;
    let rows = source_rows
        .iter()
        .zip(&stamps)
        .map(|(row, stamp)| {
            let fields = sql_fields(row)?;
            let mut values = materializer.insert_base(fields)?;
            identity.materialize(&mut values);
            stamp_row(&schema, &mut values, *stamp)?;
            materializer.finish_generated(values, &engine.crs_context())
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    // A write with no declared key replaces a stored row of the same key.
    let priors = prepared
        .current_images(engine.storage.as_ref(), args.collection, &rows)
        .await?;
    let row_policies =
        crate::query::document_ops::policy::RowWritePolicies::compile(engine, args.collection)?;
    let crs = engine.crs_context();
    let mut staged_priors = priors.clone();
    for row in &rows {
        let row_id = prepared.storage_id_for_row(args.collection, row)?;
        let prior = staged_priors
            .get(&row_id)
            .map(|r| row_object(&schema.columns, r));
        row_policies.admit_write(prior.as_ref(), &row_object(&schema.columns, row), &crs)?;
        staged_priors.insert(row_id, row.clone());
    }
    let mark = write.mark();
    let written = write.prepared().insert_rows(
        args.collection,
        rows,
        identity.declared || args.if_absent,
        args.if_absent,
        SystemStamp::or_fresh(stamps.first().copied(), permit.ordinal_admission()),
    )?;
    // The rows' R-tree entries and vector nodes commit in the rows' batch.
    write
        .stage_effects(engine, args.collection, mark, &priors)
        .await?;
    finish(
        engine,
        permit,
        ColumnarFinish {
            collection: args.collection,
            write,
            written: &written,
            removed: &[],
            returning: args.returning,
            command: "INSERT",
        },
    )
    .await
}

pub(crate) async fn update<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    request: DirectUpdate<'_>,
) -> Result<QueryResult, LiteError> {
    crate::nodedb::check_write_pressure(
        &engine.governor,
        &[nodedb_mem::EngineId::Columnar],
        "UPDATE",
    )?;
    let mut write = ColumnarWrite::begin(engine, permit, request.collection).await?;
    let schema = write.schema().clone();
    let prepared = write.prepared();
    let rows = prepared
        .current_rows(engine.storage.as_ref(), request.collection)
        .await?;
    let targets = select_rows(engine, &schema, rows, request.filters, request.keys)?;
    admit_columnar_rows(
        engine,
        request.collection,
        crate::auth::RlsOp::Update,
        &schema,
        &targets,
    )?;
    let stamps = prepared.reserve_fresh_stamps(permit.ordinal_admission(), targets.len())?;
    let materializer = DeclaredRowMaterializer::new(engine, &schema.columns)?;
    let updates = convert_typed_assignments(request.assignments, &schema.columns)?;
    let priors = images_by_id(prepared, request.collection, &targets)?;
    let mark = prepared.effects().len();
    let update_check = engine.rls_write_check(request.collection, crate::auth::RlsOp::Update)?;
    let update_policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
        request.collection,
        &update_check,
    )?;
    let crs = engine.crs_context();
    let mut written = Vec::with_capacity(targets.len());
    for (row, stamp) in targets.iter().zip(stamps) {
        let mut assigned = resolve_updates(&updates, &row_object(&schema.columns, row), &crs)?;
        if let Some(index) = schema.ts_system_idx() {
            assigned.insert(schema.columns[index].name.clone(), Value::Integer(stamp));
        }
        let values = materializer.update(row, assigned, &crs)?;
        update_policy.admit(&row_object(&schema.columns, &values), &crs)?;
        written.push(prepared.replace_row(request.collection, row, values, stamp)?);
    }
    // The rows' R-tree entries and vector nodes move in the rows' batch.
    write
        .stage_effects(engine, request.collection, mark, &priors)
        .await?;
    finish(
        engine,
        permit,
        ColumnarFinish {
            collection: request.collection,
            write,
            written: &written,
            removed: &[],
            returning: request.returning,
            command: "UPDATE",
        },
    )
    .await
}

pub(crate) async fn delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters: &[Filter],
    keys: &[SqlValue],
    returning: Option<&ResolvedReturning>,
) -> Result<QueryResult, LiteError> {
    let mut write = ColumnarWrite::begin(engine, permit, collection).await?;
    let schema = write.schema().clone();
    let prepared = write.prepared();
    let rows = prepared
        .current_rows(engine.storage.as_ref(), collection)
        .await?;
    let removed = select_rows(engine, &schema, rows, filters, keys)?;
    admit_columnar_rows(
        engine,
        collection,
        crate::auth::RlsOp::Delete,
        &schema,
        &removed,
    )?;
    let stamps = prepared.reserve_fresh_stamps(permit.ordinal_admission(), removed.len())?;
    let priors = images_by_id(prepared, collection, &removed)?;
    let mark = prepared.effects().len();
    for (row, stamp) in removed.iter().zip(&stamps) {
        prepared.delete_row(collection, row, *stamp)?;
    }
    // The rows' R-tree entries and vector nodes leave in the batch that
    // ends the rows.
    write
        .stage_effects(engine, collection, mark, &priors)
        .await?;
    finish(
        engine,
        permit,
        ColumnarFinish {
            collection,
            write,
            written: &[],
            removed: &removed,
            returning,
            command: "DELETE",
        },
    )
    .await
}

fn admit_columnar_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    op: crate::auth::RlsOp,
    schema: &ColumnarSchema,
    rows: &[Vec<Value>],
) -> Result<(), LiteError> {
    let check = engine.rls_write_check(collection, op)?;
    let policy =
        crate::query::document_ops::policy::DocumentWritePolicy::compile(collection, &check)?;
    let crs = engine.crs_context();
    for row in rows {
        policy.admit(&row_object(&schema.columns, row), &crs)?;
    }
    Ok(())
}

/// Each of `rows`, current rows of `collection` in `prepared`, by storage id.
fn images_by_id(
    prepared: &PreparedColumnarMutation,
    collection: &str,
    rows: &[Vec<Value>],
) -> Result<HashMap<String, Vec<Value>>, LiteError> {
    rows.iter()
        .map(|row| Ok((prepared.storage_id_for_row(collection, row)?, row.clone())))
        .collect()
}

fn select_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    schema: &ColumnarSchema,
    rows: Vec<Vec<Value>>,
    filters: &[Filter],
    keys: &[SqlValue],
) -> Result<Vec<Vec<Value>>, LiteError> {
    let columns = schema
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    let primary = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.primary_key)
        .collect::<Vec<_>>();
    let named = if primary.len() == 1 {
        keys.iter()
            .map(|key| crate::query::coerce::coerce_sql_value(key, &primary[0].1.column_type))
            .collect::<Result<Vec<_>, _>>()?
    } else {
        Vec::new()
    };
    let keep = filter_mask(
        &QueryResult {
            columns,
            rows: rows.clone(),
            rows_affected: 0,
            command: None,
        },
        filters,
        &engine.crs_context(),
    )?;
    Ok(rows
        .into_iter()
        .zip(keep)
        .filter_map(|(row, keep)| {
            let named_match = named.is_empty()
                || row
                    .get(primary[0].0)
                    .is_some_and(|value| named.contains(value));
            (keep && named_match).then_some(row)
        })
        .collect())
}

pub(crate) fn sql_fields(row: &[(String, SqlValue)]) -> Result<HashMap<String, Value>, LiteError> {
    row.iter()
        .map(|(name, value)| {
            Ok((
                name.clone(),
                crate::query::filter_convert::sql_value_to_value(value)?,
            ))
        })
        .collect()
}

pub(crate) fn stamp_row(
    schema: &ColumnarSchema,
    row: &mut [Value],
    stamp: i64,
) -> Result<(), LiteError> {
    if let Some(index) = schema.ts_system_idx() {
        let value = row.get_mut(index).ok_or_else(|| LiteError::BadRequest {
            detail: "columnar candidate omits its declared _ts_system cell".into(),
        })?;
        *value = Value::Integer(stamp);
    }
    Ok(())
}

pub(crate) struct ColumnarResult<'a> {
    pub collection: &'a str,
    pub schema: &'a ColumnarSchema,
    pub rows: &'a [Vec<Value>],
    pub returning: Option<&'a ResolvedReturning>,
    pub command: &'static str,
}

pub(crate) async fn prepare_result<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    request: ColumnarResult<'_>,
) -> Result<QueryResult, LiteError> {
    let affected =
        u64::try_from(request.rows.len()).map_err(|_| LiteError::ProgramLimitExceeded {
            detail: "columnar affected row count exceeds u64".into(),
        })?;
    let Some(returning) = request.returning else {
        return Ok(QueryResult {
            rows_affected: affected,
            command: Some(request.command.into()),
            ..QueryResult::empty()
        });
    };
    let result = crate::query::columnar_projection::public_storage_rows(
        engine.storage.as_ref(),
        request.collection,
        request.schema,
        QueryResult {
            columns: request
                .schema
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            rows: request.rows.to_vec(),
            rows_affected: affected,
            command: Some(request.command.into()),
        },
    )
    .await?;
    let rows = result
        .rows
        .iter()
        .map(|row| {
            Value::Object(
                result
                    .columns
                    .iter()
                    .cloned()
                    .zip(row.iter().cloned())
                    .collect(),
            )
        })
        .collect::<Vec<_>>();
    crate::query::document_ops::returning::prepare_result_ordered(
        engine,
        &rows,
        crate::query::document_ops::unit::DocumentWriteOptions::sql(
            request.command,
            Some(returning),
        ),
        affected,
        &engine.crs_context(),
        &result.columns,
    )
}

pub(super) struct ColumnarFinish<'a> {
    pub(super) collection: &'a str,
    pub(super) write: ColumnarWrite,
    pub(super) written: &'a [Vec<Value>],
    pub(super) removed: &'a [Vec<Value>],
    pub(super) returning: Option<&'a ResolvedReturning>,
    pub(super) command: &'static str,
}

pub(super) async fn finish<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    request: ColumnarFinish<'_>,
) -> Result<QueryResult, LiteError> {
    let ColumnarFinish {
        collection,
        write,
        written,
        removed,
        returning,
        command,
    } = request;
    let schema = write.schema().clone();
    let rows = if command == "DELETE" {
        removed
    } else {
        written
    };
    let result = prepare_result(
        engine,
        ColumnarResult {
            collection,
            schema: &schema,
            rows,
            returning,
            command,
        },
    )
    .await?;
    write
        .finish(engine, permit, collection, written, !rows.is_empty())
        .await?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use crate::query::engine::test_engine;
    use nodedb_types::Value;
    use nodedb_types::columnar::schema::TS_SYSTEM;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

    #[tokio::test]
    async fn returning_expression_error_keeps_the_entire_columnar_candidate_private() {
        let engine = test_engine().await;
        engine.execute_sql("CREATE COLLECTION quantities (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')").await.expect("collection");
        engine
            .execute_sql("INSERT INTO quantities (id, n) VALUES ('a', 3), ('b', 5)")
            .await
            .expect("seed");
        let before = engine
            .columnar
            .list_rows("quantities")
            .await
            .expect("before");
        let result = engine.execute_sql("INSERT INTO quantities (id, n) VALUES ('a', 2), ('b', 0) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING 10 / n AS ratio").await;
        assert!(result.is_err());
        assert_eq!(
            engine
                .columnar
                .list_rows("quantities")
                .await
                .expect("after"),
            before
        );
    }

    #[tokio::test]
    async fn generated_primary_key_reads_its_actual_fresh_system_stamp() {
        let engine = test_engine().await;
        let mut key = ColumnDef::required("key", ColumnType::Int64).with_primary_key();
        key.generated_expr = Some(TS_SYSTEM.into());
        key.generated_deps = vec![TS_SYSTEM.into()];
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required(TS_SYSTEM, ColumnType::Int64),
            key,
            ColumnDef::required("n", ColumnType::Int64).with_default("7"),
        ])
        .expect("schema");
        engine
            .columnar
            .create_collection("timed", schema, ColumnarProfile::Plain, true)
            .await
            .expect("collection");
        let result = engine
            .execute_sql("INSERT INTO timed (n) VALUES (3), (5) RETURNING key, _ts_system, n")
            .await
            .expect("generated keys");
        assert_eq!(result.rows.len(), 2);
        // The key holds the stored ordinal. `_ts_system` reads as its millisecond.
        for row in &result.rows {
            let (Value::Integer(key), Value::Integer(system_ms)) = (&row[0], &row[1]) else {
                panic!("integer key and _ts_system: {row:?}");
            };
            assert_eq!(nodedb_types::ordinal_to_ms(*key), *system_ms);
        }
        assert_ne!(result.rows[0][0], result.rows[1][0]);
    }
}
