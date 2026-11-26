// SPDX-License-Identifier: Apache-2.0
//! SQL temporal scans over retained columnar versions.

use std::sync::Arc;

use nodedb_sql::temporal::{TemporalScope, ValidTime};
use nodedb_sql::types::{EngineType, SqlPlan};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::value::Value;
use nodedb_types::{NANOS_PER_MS, SystemTimeScope};

use crate::PagedbStorageMem;
use crate::engine::columnar::{ColumnarEngine, TruncateMode};
use crate::error::LiteError;
use crate::query::engine::{LiteQueryEngine, test_engine, test_scoped_memory};

fn ordinal(ms: i64) -> i64 {
    ms * NANOS_PER_MS + 7
}

fn row(id: i64, v: i64) -> Vec<Value> {
    vec![Value::Integer(id), Value::Integer(v)]
}

/// A bitemporal input row: null audit cells, then `id` and `v`.
fn audited(id: i64, v: i64) -> Vec<Value> {
    vec![
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Integer(id),
        Value::Integer(v),
    ]
}

/// The row a bitemporal read returns for a write at millisecond `ms`.
/// A row as a scan returns it. `_ts_system` reads as epoch milliseconds.
fn stored(ms: i64, id: i64, v: i64) -> Vec<Value> {
    vec![
        Value::Integer(ms),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Integer(id),
        Value::Integer(v),
    ]
}

async fn seeded(bitemporal: bool) -> LiteQueryEngine<PagedbStorageMem> {
    let input = |id, v| {
        if bitemporal {
            audited(id, v)
        } else {
            row(id, v)
        }
    };
    let engine = test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("history", schema, ColumnarProfile::Plain, bitemporal)
        .await
        .expect("create");
    engine.register_columnar_collection("history");
    engine
        .columnar
        .insert("history", &input(1, 10), ordinal(1_000))
        .await
        .expect("insert");
    engine
        .columnar
        .update("history", &Value::Integer(1), &input(1, 20), ordinal(2_000))
        .await
        .expect("update");
    engine
        .columnar
        .insert("history", &input(2, 30), ordinal(2_000))
        .await
        .expect("second key");
    engine
}

async fn sql(
    engine: &LiteQueryEngine<PagedbStorageMem>,
    query: &str,
) -> nodedb_types::result::QueryResult {
    engine
        .execute_sql(query)
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

#[tokio::test]
async fn sql_scans_apply_cuts_before_outer_constraints() {
    let engine = seeded(true).await;
    let before = sql(&engine, "SELECT * FROM history AS OF SYSTEM TIME 999").await;
    assert!(before.rows.is_empty());
    let first = sql(
        &engine,
        "SELECT v FROM history AS OF SYSTEM TIME 1000 WHERE id = 1",
    )
    .await;
    assert_eq!(first.rows, vec![vec![Value::Integer(10)]]);
    let after = sql(&engine, "SELECT v FROM history AS OF SYSTEM TIME 2001 WHERE v > 15 ORDER BY v DESC LIMIT 1 OFFSET 1").await;
    assert_eq!(after.rows, vec![vec![Value::Integer(20)]]);
    let all = sql(&engine, "SELECT * FROM history AS OF SYSTEM TIME NULL").await;
    assert_eq!(
        all.columns,
        ["_ts_system", "_ts_valid_from", "_ts_valid_until", "id", "v"]
    );
    assert_eq!(all.rows.len(), 3);
    assert_eq!(all.rows[0], stored(1_000, 1, 10));
    assert_eq!(all.rows[1][0], Value::Integer(2_000));
    assert_eq!(all.rows[2][0], Value::Integer(2_000));
}

fn planned(engine: &LiteQueryEngine<PagedbStorageMem>, query: &str) -> SqlPlan {
    let catalog = crate::query::catalog::LiteCatalog::new(
        Arc::clone(&engine.crdt),
        Arc::clone(&engine.strict),
        Arc::clone(&engine.columnar),
        std::collections::HashMap::new(),
    );
    let mut plans =
        nodedb_sql::plan_sql(query, &catalog).unwrap_or_else(|error| panic!("{query}: {error}"));
    assert_eq!(plans.len(), 1);
    plans.remove(0)
}

#[tokio::test]
async fn nested_plans_keep_independently_scoped_child_cuts() {
    let engine = seeded(true).await;
    // SQL temporal parsing is statement-wide. These plans test child execution scopes.
    let historical = planned(&engine, "SELECT * FROM history AS OF SYSTEM TIME 1000");
    for query in [
        "WITH old AS (SELECT * FROM history) SELECT v FROM old WHERE id = 1",
        "WITH old AS (SELECT * FROM history), nested AS (SELECT * FROM old) SELECT v FROM nested",
    ] {
        let mut plan = planned(&engine, query);
        let SqlPlan::Cte(cte) = &mut plan else {
            panic!("expected CTE")
        };
        cte.definitions[0].1 = historical.clone();
        assert_eq!(
            engine
                .execute_plan(&plan)
                .await
                .expect("historical CTE")
                .rows,
            vec![vec![Value::Integer(10)]],
            "{query}"
        );
    }

    let mut aggregate = planned(&engine, "SELECT COUNT(*) FROM history");
    let SqlPlan::Aggregate { input, .. } = &mut aggregate else {
        panic!("expected aggregate")
    };
    **input = historical.clone();
    assert_eq!(
        engine
            .execute_plan(&aggregate)
            .await
            .expect("historical aggregate")
            .rows,
        vec![vec![Value::Integer(1)]]
    );

    let tail = planned(
        &engine,
        "SELECT v FROM history WHERE v < 15 ORDER BY v LIMIT 1",
    );
    let SqlPlan::Scan {
        filters,
        projection,
        sort_keys,
        limit,
        offset,
        distinct,
        window_functions,
        ..
    } = tail
    else {
        panic!("expected scan tail: {tail:?}")
    };
    let derived = SqlPlan::Subquery {
        input: Box::new(historical.clone()),
        filters,
        projection,
        window_functions,
        sort_keys,
        offset,
        distinct,
        limit,
    };
    assert_eq!(
        engine
            .execute_plan(&derived)
            .await
            .expect("historical derived table")
            .rows,
        vec![vec![Value::Integer(10)]]
    );

    for right_cut in [None, Some(2_000)] {
        let mut join = planned(
            &engine,
            "SELECT a.v, b.v FROM history a JOIN history b ON a.id = b.id",
        );
        let SqlPlan::Join { left, right, .. } = &mut join else {
            panic!("expected join")
        };
        let mut left_child = historical.clone();
        let SqlPlan::Scan { alias, .. } = &mut left_child else {
            panic!("expected historical scan")
        };
        *alias = Some("a".into());
        **left = left_child;
        if let Some(cut) = right_cut {
            let mut right_child = planned(
                &engine,
                &format!("SELECT * FROM history AS OF SYSTEM TIME {cut}"),
            );
            let SqlPlan::Scan { alias, .. } = &mut right_child else {
                panic!("expected historical scan")
            };
            *alias = Some("b".into());
            **right = right_child;
        }
        assert_eq!(
            engine
                .execute_plan(&join)
                .await
                .expect("independent join scopes")
                .rows,
            vec![vec![Value::Integer(10), Value::Integer(20)]]
        );
    }

    assert!(matches!(
        engine
            .execute_sql(
                "WITH old AS (SELECT * FROM history) SELECT * FROM old AS OF SYSTEM TIME 1000"
            )
            .await,
        Err(LiteError::Unsupported { .. })
    ));
}

#[tokio::test]
async fn delete_truncate_reinsert_and_restore_keep_retained_cuts() {
    let mut engine = seeded(true).await;
    engine
        .columnar
        .flush_collection("history")
        .await
        .expect("flush");
    engine
        .columnar
        .delete("history", &Value::Integer(1), ordinal(3_000))
        .await
        .expect("delete");
    engine
        .columnar
        .truncate(
            "history",
            TruncateMode {
                stamp: ordinal(4_000),
                erase_history: false,
            },
        )
        .await
        .expect("truncate");
    engine
        .columnar
        .insert("history", &audited(1, 40), ordinal(5_000))
        .await
        .expect("reinsert");
    engine
        .columnar
        .persist_state("history")
        .await
        .expect("persist");
    engine.columnar = Arc::new(
        ColumnarEngine::restore(
            Arc::clone(&engine.storage),
            test_scoped_memory(&engine.governor, nodedb_mem::EngineId::Columnar),
        )
        .await
        .expect("restore"),
    );
    for (cut, expected) in [
        (1_000, vec![stored(1_000, 1, 10)]),
        (3_000, vec![stored(2_000, 2, 30)]),
        (4_000, vec![]),
        (5_000, vec![stored(5_000, 1, 40)]),
    ] {
        let result = engine
            .execute_scan_at(
                "history",
                &EngineType::Columnar,
                &TemporalScope {
                    system_time: SystemTimeScope::AsOf(cut),
                    valid_time: ValidTime::Any,
                },
            )
            .await
            .expect("retained cut");
        assert_eq!(result.rows, expected, "cut {cut}");
    }
    engine
        .columnar
        .purge_bitemporal_before("history", ordinal(4_500))
        .await
        .expect("purge");
    let old = sql(&engine, "SELECT * FROM history AS OF SYSTEM TIME 1000").await;
    assert!(old.rows.is_empty());
    assert_eq!(
        sql(&engine, "SELECT * FROM history").await.rows,
        vec![stored(5_000, 1, 40)]
    );
}

#[tokio::test]
async fn unsupported_scopes_refuse_columnar_and_kv_scans() {
    let plain = seeded(false).await;
    let temporal = seeded(true).await;
    for engine in [&plain, &temporal] {
        for system_time in [
            SystemTimeScope::Pinned {
                ordinal: 1,
                cut_marker: 0,
            },
            SystemTimeScope::TxnSnapshot {
                ordinal: 1,
                cut_marker: 0,
            },
        ] {
            assert!(matches!(
                engine
                    .execute_scan_at(
                        "history",
                        &EngineType::Columnar,
                        &TemporalScope {
                            system_time,
                            valid_time: ValidTime::Any
                        }
                    )
                    .await,
                Err(LiteError::Unsupported { .. })
            ));
        }
    }
    for system_time in [SystemTimeScope::AsOf(1_000), SystemTimeScope::AllVersions] {
        for kind in [EngineType::Columnar, EngineType::KeyValue] {
            assert!(matches!(
                plain
                    .execute_scan_at(
                        "history",
                        &kind,
                        &TemporalScope {
                            system_time,
                            valid_time: ValidTime::Any
                        }
                    )
                    .await,
                Err(LiteError::Unsupported { .. })
            ));
        }
    }
    // A bitemporal columnar collection always holds its valid columns, so it
    // admits a valid-time point. A valid-time range is refused on every
    // engine, as on Origin. A plain collection and a KV scan refuse both.
    for valid_time in [ValidTime::At(1), ValidTime::Range(1, 2)] {
        for (engine, bitemporal) in [(&plain, false), (&temporal, true)] {
            for kind in [EngineType::Columnar, EngineType::KeyValue] {
                let result = engine
                    .execute_scan_at(
                        "history",
                        &kind,
                        &TemporalScope {
                            system_time: SystemTimeScope::Current,
                            valid_time,
                        },
                    )
                    .await;
                let point = matches!(valid_time, ValidTime::At(_));
                if bitemporal && point && kind == EngineType::Columnar {
                    assert!(result.is_ok(), "{valid_time:?}: {result:?}");
                } else {
                    assert!(
                        matches!(result, Err(LiteError::Unsupported { .. })),
                        "{kind:?} {valid_time:?}: {result:?}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn refused_kv_temporal_reads_preserve_buffered_writes() {
    use crate::storage::engine::{StorageEngine, WriteOp};
    use nodedb_types::Namespace;

    let engine = test_engine().await;
    let key = b"pending\0a".to_vec();
    let mut value = vec![0; 8];
    value.extend_from_slice(b"body");
    engine
        .kv_local
        .write_buf
        .lock()
        .expect("buffer")
        .ops
        .push(WriteOp::Put {
            ns: Namespace::Kv,
            key: key.clone(),
            value,
        });
    for temporal in [
        TemporalScope {
            system_time: SystemTimeScope::AsOf(1),
            valid_time: ValidTime::Any,
        },
        TemporalScope {
            system_time: SystemTimeScope::Current,
            valid_time: ValidTime::At(1),
        },
    ] {
        assert!(matches!(
            engine
                .execute_scan_at("pending", &EngineType::KeyValue, &temporal)
                .await,
            Err(LiteError::Unsupported { .. })
        ));
        assert_eq!(
            engine.kv_local.write_buf.lock().expect("buffer").ops.len(),
            1
        );
        assert!(
            engine
                .storage
                .get(Namespace::Kv, &key)
                .await
                .expect("storage")
                .is_none()
        );
    }
    let current = engine
        .execute_scan_at("pending", &EngineType::KeyValue, &TemporalScope::default())
        .await
        .expect("current");
    assert_eq!(
        current.rows,
        vec![vec![
            Value::String("a".into()),
            Value::String("body".into())
        ]]
    );
    assert!(
        engine
            .kv_local
            .write_buf
            .lock()
            .expect("buffer")
            .ops
            .is_empty()
    );
}
