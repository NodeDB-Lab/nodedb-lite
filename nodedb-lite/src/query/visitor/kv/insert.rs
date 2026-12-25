// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering for KV SqlPlan variants: KvInsert.

use nodedb_sql::types::KvInsertIntent;
use nodedb_sql::types_expr::{SqlExpr, SqlValue};

use crate::error::LiteError;
use crate::query::assignments::convert_assignments;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::encoding::{encode_kv_value, sql_value_raw_bytes};
use crate::query::visitor::adapter::LiteFut;

// ── KvInsert ─────────────────────────────────────────────────────────────────

/// Lower `SqlPlan::KvInsert` → `KvOp::{Insert, InsertIfAbsent, Put, InsertOnConflictUpdate}`.
pub(in crate::query::visitor) fn lower_kv_insert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &str,
    entries: &[(SqlValue, Vec<(String, SqlValue)>)],
    ttl_secs: &[Option<u64>],
    intent: KvInsertIntent,
    on_conflict_updates: &[(String, SqlExpr)],
    returning: Option<&nodedb_sql::types::ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    let entries = entries
        .iter()
        .map(|(key, columns)| Ok((sql_value_raw_bytes(key)?, encode_kv_value(columns)?)))
        .collect::<Result<Vec<_>, LiteError>>()?;
    let updates = convert_assignments(on_conflict_updates)?;
    let collection = collection.to_owned();
    let returning = returning.cloned();
    let entry_ttls_ms: Vec<u64> = ttl_secs
        .iter()
        .map(|s| s.map_or(0, |v| v.saturating_mul(1000)))
        .collect();
    let zero_ttls: Vec<nodedb_physical::physical_plan::KvZeroTtl> = ttl_secs
        .iter()
        .map(|s| {
            if *s == Some(0) {
                nodedb_physical::physical_plan::KvZeroTtl::Clear
            } else {
                nodedb_physical::physical_plan::KvZeroTtl::Preserve
            }
        })
        .collect();
    Ok(Box::pin(async move {
        let write_check = engine.rls_write_check(&collection, crate::auth::RlsOp::Insert)?;
        let intent = match intent {
            KvInsertIntent::Insert => nodedb_physical::physical_plan::KvBatchIntent::Insert,
            KvInsertIntent::InsertIfAbsent => {
                nodedb_physical::physical_plan::KvBatchIntent::InsertIfAbsent
            }
            KvInsertIntent::Put if !updates.is_empty() => {
                nodedb_physical::physical_plan::KvBatchIntent::Merge {
                    updates,
                    rls_write_check: write_check.clone(),
                    zero_ttls,
                }
            }
            KvInsertIntent::Put => nodedb_physical::physical_plan::KvBatchIntent::Upsert,
        };
        let command = match &intent {
            nodedb_physical::physical_plan::KvBatchIntent::Upsert => "UPSERT",
            nodedb_physical::physical_plan::KvBatchIntent::Merge { .. } => "UPDATE",
            _ => "INSERT",
        };
        crate::query::kv_ops::writes::statement::insert(
            engine,
            &collection,
            &entries,
            &entry_ttls_ms,
            &intent,
            crate::query::document_ops::unit::DocumentWriteOptions::sql_with_rls(
                command,
                returning.as_ref(),
                &write_check,
            ),
        )
        .await
    }))
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use nodedb_sql::types::KvInsertIntent;
    use nodedb_sql::types_expr::SqlValue;

    use crate::PagedbStorageMem;
    use crate::engine::array::engine::ArrayEngineState;
    use crate::engine::fts::FtsState;
    use crate::engine::spatial::SpatialIndexManager;
    use crate::engine::vector::VectorState;
    use crate::query::engine::{LiteQueryEngine, LiteQueryEngineParams};

    async fn make_engine() -> LiteQueryEngine<PagedbStorageMem> {
        let storage = Arc::new(
            PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
        );
        let crdt = Arc::new(Mutex::new(
            crate::engine::crdt::CrdtEngine::new(1).expect("crdt"),
        ));
        let governor = crate::query::engine::test_governor();
        let strict = Arc::new(crate::engine::strict::StrictEngine::new(Arc::clone(
            &storage,
        )));
        let columnar = Arc::new(crate::engine::columnar::ColumnarEngine::new(
            Arc::clone(&storage),
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        ));
        let htap = Arc::new(crate::engine::htap::HtapBridge::new());
        let timeseries = Arc::new(Mutex::new(
            crate::engine::timeseries::engine::TimeseriesEngine::new(),
        ));
        let vector_state = Arc::new(VectorState::new(
            Arc::clone(&storage),
            100,
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
        ));
        let array_state = Arc::new(tokio::sync::Mutex::new(
            ArrayEngineState::open(&storage).await.expect("array"),
        ));
        let fts_state = Arc::new(FtsState::new(Arc::clone(&governor)));
        let spatial = Arc::new(Mutex::new(SpatialIndexManager::new(
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Spatial),
        )));
        LiteQueryEngine::new(LiteQueryEngineParams {
            crdt,
            strict,
            columnar,
            htap,
            storage,
            timeseries,
            vector_state,
            array_state,
            fts_state,
            sparse_state: Arc::new(crate::engine::sparse_vector::SparseVectorState::new()),
            spatial,
            csr: Arc::new(Mutex::new(std::collections::HashMap::new())),
            governor,
            kv_local: crate::query::engine::test_kv_local(),
        })
    }

    #[tokio::test]
    async fn test_kv_insert_plain() {
        let engine = make_engine().await;
        let entries = vec![(
            SqlValue::String("key1".to_string()),
            vec![("value".to_string(), SqlValue::String("hello".to_string()))],
        )];
        let fut = super::lower_kv_insert(
            &engine,
            "mykv",
            &entries,
            &[None],
            KvInsertIntent::Put,
            &[],
            None,
        )
        .expect("lower");
        let r = fut.await.expect("execute");
        assert_eq!(r.rows_affected, 1);
    }

    #[tokio::test]
    async fn test_kv_insert_duplicate_raises() {
        let engine = make_engine().await;
        let entries = vec![(
            SqlValue::String("dup_key".to_string()),
            vec![("value".to_string(), SqlValue::Int(42))],
        )];
        super::lower_kv_insert(
            &engine,
            "mykv2",
            &entries,
            &[],
            KvInsertIntent::Put,
            &[],
            None,
        )
        .unwrap()
        .await
        .unwrap();
        // Second INSERT (not PUT) on same key should error.
        let err = super::lower_kv_insert(
            &engine,
            "mykv2",
            &entries,
            &[],
            KvInsertIntent::Insert,
            &[],
            None,
        )
        .unwrap()
        .await;
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn test_kv_insert_if_absent_no_op() {
        let engine = make_engine().await;
        let entries = vec![(
            SqlValue::String("absent_key".to_string()),
            vec![("value".to_string(), SqlValue::Int(1))],
        )];
        super::lower_kv_insert(
            &engine,
            "mykv3",
            &entries,
            &[],
            KvInsertIntent::Put,
            &[],
            None,
        )
        .unwrap()
        .await
        .unwrap();
        // InsertIfAbsent should succeed silently (0 rows affected).
        let r = super::lower_kv_insert(
            &engine,
            "mykv3",
            &entries,
            &[],
            KvInsertIntent::InsertIfAbsent,
            &[],
            None,
        )
        .unwrap()
        .await
        .unwrap();
        assert_eq!(r.rows_affected, 0);
    }

    #[tokio::test]
    async fn test_kv_insert_multi_column_value() {
        let engine = make_engine().await;
        let entries = vec![(
            SqlValue::String("mkey".to_string()),
            vec![
                ("field_a".to_string(), SqlValue::Int(10)),
                ("field_b".to_string(), SqlValue::String("foo".to_string())),
            ],
        )];
        let fut = super::lower_kv_insert(
            &engine,
            "mykv4",
            &entries,
            &[],
            KvInsertIntent::Put,
            &[],
            None,
        )
        .expect("lower");
        let r = fut.await.expect("execute");
        assert_eq!(r.rows_affected, 1);
    }

    /// A typed row a SQL insert stores takes an `INCR` on its integer
    /// column: the insert and the shared atomics use one body encoding.
    #[tokio::test]
    async fn a_sql_inserted_typed_row_takes_an_incr() {
        use nodedb_physical::physical_plan::KvCounterShape;
        use nodedb_types::value::Value;

        let engine = make_engine().await;
        let entries = vec![(
            SqlValue::String("k".to_string()),
            vec![
                ("n".to_string(), SqlValue::Int(5)),
                ("label".to_string(), SqlValue::String("x".to_string())),
            ],
        )];
        super::lower_kv_insert(
            &engine,
            "ctr",
            &entries,
            &[None],
            KvInsertIntent::Put,
            &[],
            None,
        )
        .expect("lower insert")
        .await
        .expect("insert");

        crate::query::kv_ops::writes::kv_incr(&engine, "ctr", b"k", 3, 0, &KvCounterShape::Raw)
            .await
            .expect("incr on the integer column");

        let stored = crate::query::kv_ops::reads::kv_get(&engine, "ctr", b"k", None)
            .await
            .expect("get");
        let Value::Bytes(bytes) = &stored.rows[0][1] else {
            panic!("value column is not bytes");
        };
        let row = crate::query::kv_ops::body::decode_kv_map(bytes)
            .expect("decode")
            .expect("map body");
        assert_eq!(row.get("n"), Some(&Value::Integer(8)));
        assert_eq!(row.get("label"), Some(&Value::String("x".into())));
    }

    /// `ON CONFLICT DO UPDATE SET n = n + 1` evaluates against the existing
    /// row, not the incoming one. End-to-end through
    /// `lower_kv_insert` → `KvOp::InsertOnConflictUpdate` → the KV engine.
    #[tokio::test]
    async fn test_kv_insert_on_conflict_expr_evaluates_against_existing_row() {
        use nodedb_sql::types_expr::{BinaryOp, SqlExpr};

        let engine = make_engine().await;
        let seed = vec![(
            SqlValue::String("k".to_string()),
            vec![("n".to_string(), SqlValue::Int(1))],
        )];
        super::lower_kv_insert(
            &engine,
            "mykv5",
            &seed,
            &[None],
            KvInsertIntent::Put,
            &[],
            None,
        )
        .expect("lower seed")
        .await
        .expect("seed");

        let entries = vec![(
            SqlValue::String("k".to_string()),
            vec![("n".to_string(), SqlValue::Int(99))],
        )];
        let on_conflict = vec![(
            "n".to_string(),
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "n".to_string(),
                }),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
            },
        )];
        let r = super::lower_kv_insert(
            &engine,
            "mykv5",
            &entries,
            &[],
            KvInsertIntent::Put,
            &on_conflict,
            None,
        )
        .expect("lower")
        .await
        .expect("execute");
        assert_eq!(r.rows_affected, 1);

        let stored = crate::query::kv_ops::reads::kv_get(&engine, "mykv5", b"k", None)
            .await
            .expect("get");
        let nodedb_types::value::Value::Bytes(bytes) = &stored.rows[0][1] else {
            panic!("value column is not bytes");
        };
        let map = crate::query::kv_ops::body::decode_kv_map(bytes)
            .expect("decode row")
            .expect("map body");
        // `n + 1` against the existing row (1), not the incoming row (99).
        assert_eq!(map.get("n"), Some(&nodedb_types::value::Value::Integer(2)));
    }
}
