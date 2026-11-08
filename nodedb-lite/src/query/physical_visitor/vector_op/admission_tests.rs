// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use nodedb_physical::physical_plan::{MetaOp, VectorOp};
use nodedb_types::Surrogate;

use super::{
    execute_vector_op, execute_vector_op_admitted,
    tests::{make_engine, qc},
};
use crate::nodedb::LockExt;
use crate::query::physical_visitor::adapter::LiteDataPlaneVisitor;

fn insert() -> VectorOp {
    VectorOp::Insert {
        collection: qc("col"),
        vector: vec![1.0, 0.0],
        dim: 2,
        field_name: String::new(),
        surrogate: Surrogate::new(1u32),
        pk_bytes: None,
        provenance: None,
    }
}

#[tokio::test]
async fn physical_vector_source_writes_wait_and_reuse_admission() {
    let engine = make_engine().await;
    let permit = engine.fts_state.admit_exclusive().await.unwrap();
    let op = insert();
    let mut write = execute_vector_op(&engine, &op).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut write)
            .await
            .is_err()
    );
    assert!(
        !engine
            .crdt
            .lock_or_recover()
            .exists("col", &Surrogate::new(1u32).to_string())
    );
    drop(permit);
    write.await.unwrap();
    assert!(
        engine
            .crdt
            .lock_or_recover()
            .exists("col", &Surrogate::new(1u32).to_string())
    );

    let permit = engine.fts_state.admit_exclusive().await.unwrap();
    let delete = VectorOp::Delete {
        collection: qc("col"),
        vector_id: 0,
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        execute_vector_op_admitted(&engine, Some(&permit), &delete).unwrap(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        !engine
            .crdt
            .lock_or_recover()
            .exists("col", &Surrogate::new(1u32).to_string())
    );
}

#[tokio::test]
async fn physical_crdt_purge_waits_and_reuses_admission() {
    use nodedb_physical::PhysicalTaskVisitor;
    let engine = make_engine().await;
    engine
        .crdt
        .lock_or_recover()
        .set_fields("col", "a", &[("value", loro::LoroValue::I64(1))])
        .unwrap();
    let op = MetaOp::TemporalPurgeCrdt {
        tenant_id: 0,
        collection: qc("col"),
        cutoff_system_ms: 0,
    };
    let permit = engine.fts_state.admit_exclusive().await.unwrap();
    let mut visitor = LiteDataPlaneVisitor::new(&engine);
    let mut purge = visitor.meta(&op).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut purge)
            .await
            .is_err()
    );
    drop(permit);
    purge.await.unwrap();
    assert!(engine.crdt.lock_or_recover().exists("col", "a"));

    let permit = engine.fts_state.admit_exclusive().await.unwrap();
    let mut visitor = LiteDataPlaneVisitor {
        engine: &engine,
        permit: Some(&permit),
    };
    tokio::time::timeout(Duration::from_secs(5), visitor.meta(&op).unwrap())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn physical_source_dispatch_reports_the_retained_commit_error() {
    use crate::error::LiteError;
    use nodedb_physical::PhysicalTaskVisitor;
    let engine = make_engine().await;
    let permit = engine.fts_state.admit_exclusive().await.unwrap();
    engine
        .fts_state
        .commits
        .fence("receipt unreadable. Reopen the database".into());
    let mut visitor = LiteDataPlaneVisitor::new(&engine);
    assert!(
        matches!(visitor.vector(&insert()), Err(LiteError::Storage { ref detail }) if detail.contains("receipt unreadable"))
    );
    drop(permit);
}
