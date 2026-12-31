// SPDX-License-Identifier: Apache-2.0

//! Regression tests for `nodedb-lite#70` (P0: edit of remote row lost at
//! Origin) and `nodedb-lite#71` (P1: pushed remote row overwrites unsent local
//! edit).

use std::collections::HashMap;
use std::sync::Arc;

use loro::{ExportMode, LoroDoc, LoroValue};
use nodedb_client::NodeDb;
use nodedb_types::Value;

use crate::config::LiteConfig;
use crate::nodedb::{NodeDbLite, RemoteRow};
use crate::storage::pagedb_storage::PagedbStorageMem;

async fn open_sync_db(auto_flush_ms: u64) -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

fn msgpack_row(id: &str, title: &str, note: &str) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("title".to_string(), Value::String(title.into())),
        ("note".to_string(), Value::String(note.into())),
    ])))
    .expect("encode row")
}

fn origin_row_field(doc: &LoroDoc, collection: &str, id: &str, field: &str) -> Option<String> {
    let LoroValue::Map(root) = doc.get_deep_value() else {
        return None;
    };
    let LoroValue::Map(rows) = root.get(collection)? else {
        return None;
    };
    let LoroValue::Map(row) = rows.get(id)? else {
        return None;
    };
    match row.get(field)? {
        LoroValue::String(s) => Some(s.to_string()),
        _ => None,
    }
}

/// `#70`: Editing a row created on another device preserves the edit at Origin
/// across all four pre-fill matrix cells (`A=20/B=0`, `A=0/B=20`, `A=20/B=20`,
/// `A=0/B=0`) with zero causal frontier gap (`#61` non-regression).
#[tokio::test]
async fn edit_of_remote_row_with_crdt_bytes_survives_merge_at_origin() {
    for (a_seed, b_seed) in [(20usize, 0usize), (0, 20), (20, 20), (0, 0)] {
        let a = open_sync_db(0).await;
        let b = open_sync_db(0).await;
        for db in [&a, &b] {
            db.execute_sql("CREATE COLLECTION c", &[])
                .await
                .expect("create");
        }
        for i in 0..a_seed {
            a.execute_sql(
                &format!("INSERT INTO c (id, title, note) VALUES ('a{i}', 't', 'n')"),
                &[],
            )
            .await
            .expect("seed a");
        }
        for i in 0..b_seed {
            b.execute_sql(
                &format!("INSERT INTO c (id, title, note) VALUES ('b{i}', 't', 'n')"),
                &[],
            )
            .await
            .expect("seed b");
        }
        a.execute_sql(
            "INSERT INTO c (id, title, note) VALUES ('x', 't1', 'n1')",
            &[],
        )
        .await
        .expect("a insert x");

        let a_deltas = a.pending_crdt_deltas().expect("a deltas");
        let origin = LoroDoc::new();
        for d in &a_deltas {
            let status = origin.import(&d.delta_bytes).expect("origin import a");
            assert!(
                status.pending.is_none(),
                "a delta must have no pending deps (a={a_seed}, b={b_seed})"
            );
        }
        let crdt_bytes = origin.export(ExportMode::all_updates()).expect("export");
        let payload = msgpack_row("x", "t1", "n1");
        b.apply_remote_row(
            "c",
            "x",
            RemoteRow::all_time_with_crdt(&payload, &crdt_bytes),
        )
        .await
        .expect("b apply remote x");

        b.execute_sql("UPDATE c SET note = 'n2' WHERE id = 'x'", &[])
            .await
            .expect("b update x");

        let b_deltas = b.pending_crdt_deltas().expect("b deltas");
        for d in &b_deltas {
            let status = origin.import(&d.delta_bytes).expect("origin import b");
            assert!(
                status.pending.is_none(),
                "b delta must have no pending deps (a={a_seed}, b={b_seed})"
            );
        }
        assert_eq!(
            origin_row_field(&origin, "c", "x", "note").as_deref(),
            Some("n2"),
            "b edit lost at origin for matrix cell a={a_seed}, b={b_seed}"
        );
        assert_eq!(
            origin_row_field(&origin, "c", "x", "title").as_deref(),
            Some("t1"),
            "untouched field lost for matrix cell a={a_seed}, b={b_seed}"
        );
    }
}

/// `#70`: Concurrent field edits by A (`title`) and B (`note`) both survive at Origin.
#[tokio::test]
async fn concurrent_field_edits_on_remote_row_both_survive() {
    let a = open_sync_db(0).await;
    let b = open_sync_db(0).await;
    for db in [&a, &b] {
        db.execute_sql("CREATE COLLECTION c", &[])
            .await
            .expect("create");
    }
    a.execute_sql(
        "INSERT INTO c (id, title, note) VALUES ('x', 't1', 'n1')",
        &[],
    )
    .await
    .expect("a insert x");
    let origin = LoroDoc::new();
    for d in a.pending_crdt_deltas().expect("a deltas") {
        origin.import(&d.delta_bytes).expect("import a seed");
    }
    let crdt_bytes = origin.export(ExportMode::all_updates()).expect("export");
    b.apply_remote_row(
        "c",
        "x",
        RemoteRow::all_time_with_crdt(&msgpack_row("x", "t1", "n1"), &crdt_bytes),
    )
    .await
    .expect("b apply remote x");

    a.execute_sql("UPDATE c SET title = 't2' WHERE id = 'x'", &[])
        .await
        .expect("a edit title");
    b.execute_sql("UPDATE c SET note = 'n2' WHERE id = 'x'", &[])
        .await
        .expect("b edit note");

    for d in a.pending_crdt_deltas().expect("a deltas") {
        origin.import(&d.delta_bytes).expect("import a edit");
    }
    for d in b.pending_crdt_deltas().expect("b deltas") {
        origin.import(&d.delta_bytes).expect("import b edit");
    }
    assert_eq!(
        origin_row_field(&origin, "c", "x", "title").as_deref(),
        Some("t2")
    );
    assert_eq!(
        origin_row_field(&origin, "c", "x", "note").as_deref(),
        Some("n2")
    );
}

/// `#71`: Pushed remote row preserves unsent local field edit, merges remote
/// untouched field, and emits zero echo deltas.
#[tokio::test]
async fn remote_push_preserves_unsent_local_edit_without_echo() {
    let db = open_sync_db(0).await;
    db.execute_sql("CREATE COLLECTION c", &[])
        .await
        .expect("create");
    db.apply_remote_row("c", "x", RemoteRow::all_time(&msgpack_row("x", "t1", "n1")))
        .await
        .expect("initial remote");

    db.execute_sql("UPDATE c SET title = 'local edit' WHERE id = 'x'", &[])
        .await
        .expect("local edit");
    let before = db.pending_crdt_deltas().expect("pending").len();
    assert_eq!(before, 1);

    db.apply_remote_row(
        "c",
        "x",
        RemoteRow::all_time(&msgpack_row("x", "t1", "peer edit")),
    )
    .await
    .expect("remote push while local edit pending");

    assert_eq!(
        db.pending_crdt_deltas().expect("pending").len(),
        before,
        "remote push must not emit echo delta"
    );
    let rows = db
        .execute_sql("SELECT title, note FROM c WHERE id = 'x'", &[])
        .await
        .expect("select")
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            Value::String("local edit".into()),
            Value::String("peer edit".into()),
        ]]
    );
}

/// `#71`: Remote delete while local edit is queued keeps the row visible;
/// local delete while remote upsert arrives keeps the row deleted locally.
#[tokio::test]
async fn remote_delete_and_local_delete_preserve_pending_intent() {
    let db = open_sync_db(0).await;
    db.execute_sql("CREATE COLLECTION c", &[])
        .await
        .expect("create");
    db.apply_remote_row("c", "x", RemoteRow::all_time(&msgpack_row("x", "t1", "n1")))
        .await
        .expect("seed x");
    db.execute_sql("UPDATE c SET title = 'local edit' WHERE id = 'x'", &[])
        .await
        .expect("edit x");
    db.apply_remote_row("c", "x", RemoteRow::Delete)
        .await
        .expect("remote delete x");
    let rows = db
        .execute_sql("SELECT title FROM c WHERE id = 'x'", &[])
        .await
        .expect("select x")
        .rows;
    assert_eq!(rows, vec![vec![Value::String("local edit".into())]]);

    db.apply_remote_row("c", "y", RemoteRow::all_time(&msgpack_row("y", "t1", "n1")))
        .await
        .expect("seed y");
    db.execute_sql("DELETE FROM c WHERE id = 'y'", &[])
        .await
        .expect("delete y");
    db.apply_remote_row(
        "c",
        "y",
        RemoteRow::all_time(&msgpack_row("y", "remote", "update")),
    )
    .await
    .expect("remote upsert y");
    let y_rows = db
        .execute_sql("SELECT title FROM c WHERE id = 'y'", &[])
        .await
        .expect("select y")
        .rows;
    assert!(y_rows.is_empty(), "local delete must win while pending");
}

/// `#71`: Rejecting a pending delta after a remote push rolls back to the
/// **newer** remote row (not the stale pre-push history image).
#[tokio::test]
async fn reject_delta_after_remote_push_restores_newer_remote_row() {
    let db = open_sync_db(0).await;
    db.execute_sql("CREATE COLLECTION c", &[])
        .await
        .expect("create");
    db.apply_remote_row("c", "x", RemoteRow::all_time(&msgpack_row("x", "t1", "n1")))
        .await
        .expect("seed");
    db.execute_sql("UPDATE c SET title = 'local edit' WHERE id = 'x'", &[])
        .await
        .expect("local edit");
    let mid = db.pending_crdt_deltas().expect("pending")[0].mutation_id;

    db.apply_remote_row(
        "c",
        "x",
        RemoteRow::all_time(&msgpack_row("x", "origin-v2", "peer-v2")),
    )
    .await
    .expect("remote push v2");

    db.reject_delta(mid).await.expect("reject delta");
    let rows = db
        .execute_sql("SELECT title, note FROM c WHERE id = 'x'", &[])
        .await
        .expect("select")
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            Value::String("origin-v2".into()),
            Value::String("peer-v2".into()),
        ]]
    );
}
