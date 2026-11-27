// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::value::Value;

use crate::storage::pagedb_storage::PagedbStorageMem;

use crate::nodedb::{LockExt, NodeDbLite};
use crate::sync::RemoteRow;

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

#[tokio::test]
async fn a_pushed_document_row_lands_in_its_loro_document() {
    let db = open_db().await;
    let mut fields = HashMap::new();
    fields.insert("name".to_string(), Value::String("ada".into()));
    let row = nodedb_types::value_to_msgpack(&Value::Object(fields)).expect("encode");

    db.apply_remote_row("people", "p1", RemoteRow::all_time(&row))
        .await
        .expect("apply row");

    let stored = db.crdt.lock_or_recover().read("people", "p1");
    let Some(loro::LoroValue::Map(map)) = stored else {
        panic!("row p1 is not a map: {stored:?}");
    };
    assert_eq!(
        map.get("name"),
        Some(&loro::LoroValue::String("ada".to_string().into()))
    );
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());
}

#[tokio::test]
async fn a_pushed_document_payload_that_is_not_a_row_map_is_refused() {
    let db = open_db().await;
    let scalar = nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("encode");

    let err = db
        .apply_remote_row("people", "p1", RemoteRow::all_time(&scalar))
        .await
        .expect_err("a scalar is not a row");
    assert!(
        err.message().contains("row push for 'people'/'p1'"),
        "{err}"
    );
}

/// Origin pushes a typed row as a native tagged object. Each field lands in
/// Loro through the shared encoding and reads back with its type.
#[tokio::test]
async fn a_pushed_native_row_keeps_its_typed_fields() {
    let db = open_db().await;
    let price = Value::Decimal("12.50".parse().expect("decimal"));
    let uid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let fields = HashMap::from([
        ("price".to_string(), price.clone()),
        ("uid".to_string(), uid.clone()),
    ]);
    let row = zerompk::to_msgpack_vec(&Value::Object(fields)).expect("native row");

    db.apply_remote_row("orders", "o1", RemoteRow::all_time(&row))
        .await
        .expect("apply native row");

    let stored = db
        .crdt
        .lock_or_recover()
        .read("orders", "o1")
        .expect("row o1");
    let fields = crate::nodedb::convert::loro_row_fields(&stored).expect("typed fields");
    assert_eq!(fields.get("price"), Some(&price));
    assert_eq!(fields.get("uid"), Some(&uid));
}
/// The interval list a remote delta names for row `id`: all time.
fn all_time(id: &str) -> Vec<nodedb_types::sync::wire::RowValidInterval> {
    vec![nodedb_types::sync::wire::RowValidInterval {
        document_id: id.to_owned(),
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
    }]
}

fn remote_edge_snapshot() -> Vec<u8> {
    let mut source = crate::engine::crdt::CrdtEngine::new(37).expect("source engine");
    source
        .upsert(
            "__edges__g",
            "1:a|1:E|1:b|0",
            &[
                ("src", loro::LoroValue::String("a".into())),
                ("label", loro::LoroValue::String("E".into())),
                ("dst", loro::LoroValue::String("b".into())),
            ],
        )
        .expect("edge row");
    source.pending_deltas()[0].delta_bytes.clone()
}

#[tokio::test]
async fn an_edge_import_waits_for_the_graph_write_gate() {
    let db = open_db().await;
    let held = db.query_engine.edge_write_gates.lock("g").await;
    let snapshot = remote_edge_snapshot();
    let intervals = all_time("1:a|1:E|1:b|0");
    let mut import = Box::pin(db.import_remote_deltas("__edges__g", &snapshot, &intervals));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut import)
            .await
            .is_err()
    );
    assert!(
        !db.crdt
            .lock_or_recover()
            .exists("__edges__g", "1:a|1:E|1:b|0")
    );
    drop(held);
    import.await.expect("import edge");
    assert!(db.csr.lock_or_recover()["g"].node_id_raw("a").is_some());
}

#[tokio::test]
async fn remote_edge_rows_refresh_graph_traversal_after_insert_and_delete() {
    use nodedb_client::NodeDbGraph;
    use nodedb_types::{graph::Direction, id::NodeId};
    let db = open_db().await;
    let held = db.query_engine.edge_write_gates.lock("g").await;
    let payload = nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(HashMap::from([
        ("src".into(), Value::String("a".into())),
        ("label".into(), Value::String("E".into())),
        ("dst".into(), Value::String("b".into())),
    ])))
    .expect("encode edge");
    let id = nodedb_types::id::EdgeId::try_first(
        NodeId::try_new("a").expect("a"),
        NodeId::try_new("b").expect("b"),
        "E",
    )
    .expect("edge")
    .to_string();
    let mut apply = Box::pin(db.apply_remote_row("__edges__g", &id, RemoteRow::all_time(&payload)));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut apply)
            .await
            .is_err()
    );
    drop(held);
    apply.await.expect("apply edge");
    let start = NodeId::try_new("a").expect("node");
    assert_eq!(
        db.graph_traverse("g", &start, 1, Direction::Out, None)
            .await
            .expect("traverse")
            .edges
            .len(),
        1
    );
    db.apply_remote_row("__edges__g", &id, RemoteRow::Delete)
        .await
        .expect("delete edge");
    assert!(
        db.graph_traverse("g", &start, 1, Direction::Out, None)
            .await
            .expect("traverse")
            .edges
            .is_empty()
    );
    assert!(db.pending_crdt_deltas().expect("pending deltas").is_empty());
}
#[tokio::test]
async fn canonical_remote_edge_deltas_remove_deleted_adjacency() {
    let db = open_db().await;
    let mut source = crate::engine::crdt::CrdtEngine::new(38).expect("source");
    let id = "1:a|1:E|1:b|0";
    source
        .upsert(
            "__edges__g",
            id,
            &[
                ("src", loro::LoroValue::String("a".into())),
                ("label", loro::LoroValue::String("E".into())),
                ("dst", loro::LoroValue::String("b".into())),
            ],
        )
        .expect("edge");
    db.import_remote_deltas(
        "__edges__g",
        &source.pending_deltas()[0].delta_bytes,
        &all_time(id),
    )
    .await
    .expect("import");
    source.delete("__edges__g", id).expect("delete");
    db.import_remote_deltas("__edges__g", &source.pending_deltas()[1].delta_bytes, &[])
        .await
        .expect("import delete");
    assert_eq!(db.csr.lock_or_recover()["g"].edge_count(), 0);
}

#[tokio::test]
async fn a_remote_edge_delta_with_changed_key_endpoints_clears_adjacency_and_returns_an_error() {
    let db = open_db().await;
    let mut source = crate::engine::crdt::CrdtEngine::new(39).expect("source");
    let id = "1:a|1:E|1:b|0";
    source
        .upsert(
            "__edges__g",
            id,
            &[
                ("src", loro::LoroValue::String("a".into())),
                ("label", loro::LoroValue::String("E".into())),
                ("dst", loro::LoroValue::String("b".into())),
            ],
        )
        .expect("edge");
    db.import_remote_deltas(
        "__edges__g",
        &source.pending_deltas()[0].delta_bytes,
        &all_time(id),
    )
    .await
    .expect("import");
    source
        .set_fields(
            "__edges__g",
            id,
            &[("dst", loro::LoroValue::String("c".into()))],
        )
        .expect("change");
    let error = db
        .import_remote_deltas(
            "__edges__g",
            &source.pending_deltas()[1].delta_bytes,
            &all_time(id),
        )
        .await
        .expect_err("key endpoints differ");
    assert!(error.message().contains("disagrees with its edge key"));
    assert_eq!(db.csr.lock_or_recover()["g"].edge_count(), 0);
    db.csr.lock_or_recover().clear();
    db.rebuild_graph_indices().await.expect("rebuild graph");
    assert_eq!(db.csr.lock_or_recover()["g"].edge_count(), 0);
}

#[tokio::test]
async fn opening_a_store_with_a_corrupt_graph_history_key_returns_the_read_error() {
    use crate::storage::engine::StorageEngine;
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    crate::engine::graph::history::set_bitemporal(&storage, "g", true)
        .await
        .expect("graph metadata");
    let mut key = 1_u32.to_be_bytes().to_vec();
    key.extend_from_slice(b"g");
    key.push(0);
    storage
        .put(nodedb_types::Namespace::GraphHistory, &key, &[0; 8])
        .await
        .expect("corrupt history row");
    let error = match NodeDbLite::open(storage).await {
        Ok(_) => panic!("a corrupt graph history key must stop open"),
        Err(error) => error,
    };
    assert!(
        error
            .message()
            .contains("graph history key: no edge key length"),
        "{error}"
    );
}

/// The live edges of `g` that leave `from`.
async fn out_edges(db: &NodeDbLite<PagedbStorageMem>, from: &str) -> usize {
    use nodedb_client::NodeDbGraph;
    let start = nodedb_types::id::NodeId::try_new(from).expect("node");
    db.graph_traverse("g", &start, 1, nodedb_types::graph::Direction::Out, None)
        .await
        .expect("traverse")
        .edges
        .iter()
        .filter(|edge| edge.from == start)
        .count()
}

/// A peer delta applied through the SQL CRDT apply operation refreshes the
/// CSR once its batch commits, and holds the graph write gate until then.
#[tokio::test]
async fn a_peer_edge_delta_applied_through_sql_updates_graph_traversal() {
    use crate::query::crdt_ops::write::{PeerDelta, handle_apply};
    let db = open_db().await;
    let id = "1:a|1:E|1:b|0";
    let mut source = crate::engine::crdt::CrdtEngine::new(40).expect("source");
    source
        .upsert(
            "__edges__g",
            id,
            &[
                ("src", loro::LoroValue::String("a".into())),
                ("label", loro::LoroValue::String("E".into())),
                ("dst", loro::LoroValue::String("b".into())),
            ],
        )
        .expect("edge");
    let insert = source.pending_deltas()[0].delta_bytes.clone();
    let held = db.query_engine.edge_write_gates.lock("g").await;
    let mut apply = Box::pin(handle_apply(
        &db.query_engine,
        PeerDelta {
            collection: "__edges__g",
            document_id: id,
            delta: &insert,
            mutation_id: 0,
            valid_time: Default::default(),
        },
    ));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut apply)
            .await
            .is_err(),
        "the apply waits for the graph write gate"
    );
    drop(held);
    apply.await.expect("apply peer edge");
    assert_eq!(out_edges(&db, "a").await, 1);

    source.delete("__edges__g", id).expect("delete");
    handle_apply(
        &db.query_engine,
        PeerDelta {
            collection: "__edges__g",
            document_id: id,
            delta: &source.pending_deltas()[1].delta_bytes,
            mutation_id: 0,
            valid_time: Default::default(),
        },
    )
    .await
    .expect("apply peer delete");
    assert_eq!(out_edges(&db, "a").await, 0);
}

/// Rejecting a local edge delta rolls its row back, and the CSR drops the edge.
#[tokio::test]
async fn a_rejected_local_edge_leaves_graph_traversal() {
    use nodedb_client::NodeDbGraph;
    let db = open_db().await;
    let (a, b) = (
        nodedb_types::id::NodeId::try_new("a").expect("a"),
        nodedb_types::id::NodeId::try_new("b").expect("b"),
    );
    db.graph_insert_edge("g", &a, &b, "E", None)
        .await
        .expect("insert edge");
    assert_eq!(out_edges(&db, "a").await, 1);
    let mutation_id = db
        .pending_crdt_deltas()
        .expect("pending")
        .iter()
        .rev()
        .find(|delta| delta.collection == "__edges__g")
        .expect("pending edge delta")
        .mutation_id;
    db.reject_delta(mutation_id).await.expect("reject edge");
    assert_eq!(out_edges(&db, "a").await, 0);
    assert!(db.fts_state.commits.check_available().is_ok());
}
