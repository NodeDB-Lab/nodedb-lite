// SPDX-License-Identifier: Apache-2.0

//! Integration tests for declared primary keys on schemaless document
//! collections (both custom key names like `sku` and explicit `id PRIMARY KEY`).

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec(db: &Db, sql: &str) -> QueryResult {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn fail(db: &Db, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: expected refusal"))
}

fn doc_with(id: &str, fields: &[(&str, Value)]) -> Document {
    let mut doc = Document::new(id);
    for (k, v) in fields {
        doc.set(*k, v.clone());
    }
    doc
}

fn decode_envelope_fields(result: &QueryResult, row_idx: usize) -> Value {
    let Value::Bytes(bytes) = &result.rows[row_idx][1] else {
        panic!("expected payload bytes at envelope column 1");
    };
    nodedb_types::decode_object(bytes).expect("decode envelope object")
}

fn assert_constraint(err: &NodeDbError, wanted: &str) {
    assert_eq!(err.code(), ErrorCode::CONSTRAINT_VIOLATION, "{err}");
    assert!(
        matches!(
            err.details(),
            ErrorDetails::ConstraintViolation { constraint, .. } if constraint == wanted
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn custom_primary_key_insert_select_returning_and_identity_checks() {
    let db = open().await;
    exec(
        &db,
        "CREATE COLLECTION items (sku TEXT PRIMARY KEY, name TEXT, qty INT DEFAULT 1)",
    )
    .await;

    let empty = exec(&db, "SELECT * FROM items").await;
    assert_eq!(empty.columns, ["sku", "document"]);
    assert!(empty.rows.is_empty());

    let inserted = exec(
        &db,
        "INSERT INTO items (sku, name, qty) VALUES ('p1', 'widget', 2), (42, 'bolt', 5) RETURNING *",
    )
    .await;
    assert!(
        !inserted.columns.iter().any(|c| c == "id"),
        "{:?}",
        inserted.columns
    );
    assert!(
        inserted.columns.iter().any(|c| c == "sku"),
        "{:?}",
        inserted.columns
    );
    assert_eq!(inserted.rows.len(), 2);
    let sku_idx = inserted
        .columns
        .iter()
        .position(|c| c == "sku")
        .expect("sku column");
    assert_eq!(inserted.rows[0][sku_idx], Value::String("p1".into()));
    assert_eq!(inserted.rows[1][sku_idx], Value::Integer(42));

    let dup = fail(&db, "INSERT INTO items (sku, name) VALUES ('p1', 'dup')").await;
    assert_constraint(&dup, "unique");
    assert_eq!(
        fail(&db, "INSERT INTO items (name) VALUES ('anon')")
            .await
            .code(),
        ErrorCode::BAD_REQUEST
    );
    assert_eq!(
        fail(
            &db,
            "INSERT INTO items (sku, name) VALUES (NULL, 'null_pk')"
        )
        .await
        .code(),
        ErrorCode::BAD_REQUEST
    );

    let all = exec(&db, "SELECT * FROM items ORDER BY sku").await;
    assert_eq!(all.columns, ["sku", "document"]);
    assert_eq!(all.rows.len(), 2);
    assert_eq!(all.rows[0][0], Value::String("42".into()));
    assert_eq!(all.rows[1][0], Value::String("p1".into()));
    for idx in 0..all.rows.len() {
        let Value::Object(fields) = decode_envelope_fields(&all, idx) else {
            panic!("object payload");
        };
        assert!(!fields.contains_key("id"), "{fields:?}");
    }

    let by_str = exec(&db, "SELECT * FROM items WHERE sku = 'p1'").await;
    assert_eq!(by_str.columns, ["sku", "document"]);
    assert_eq!(by_str.rows.len(), 1);
    assert_eq!(by_str.rows[0][0], Value::String("p1".into()));

    let by_int = exec(&db, "SELECT * FROM items WHERE sku = 42").await;
    assert_eq!(by_int.columns, ["sku", "document"]);
    assert_eq!(by_int.rows.len(), 1);
    assert_eq!(by_int.rows[0][0], Value::String("42".into()));

    let by_phantom_id = exec(&db, "SELECT * FROM items WHERE id = 'p1'").await;
    assert_eq!(by_phantom_id.columns, ["sku", "document"]);
    assert!(by_phantom_id.rows.is_empty());

    let computed = exec(&db, "SELECT *, qty + 1 AS next FROM items WHERE sku = 'p1'").await;
    assert!(
        !computed.columns.iter().any(|c| c == "id"),
        "{:?}",
        computed.columns
    );
    assert!(computed.columns.iter().any(|c| c == "sku"));
    let next_idx = computed
        .columns
        .iter()
        .position(|c| c == "next")
        .expect("next column");
    assert_eq!(computed.rows[0][next_idx], Value::Integer(3));

    let semi = exec(
        &db,
        "SELECT * FROM items WHERE EXISTS (SELECT 1 FROM items AS sub WHERE sub.sku = items.sku) ORDER BY sku",
    )
    .await;
    assert_eq!(semi.columns, ["sku", "document"]);
    assert_eq!(semi.rows.len(), 2);

    exec(
        &db,
        "CREATE COLLECTION tags (sku TEXT PRIMARY KEY, tag TEXT)",
    )
    .await;
    exec(&db, "INSERT INTO tags (sku, tag) VALUES ('p1', 'sale')").await;
    let joined = exec(&db, "SELECT * FROM items JOIN tags ON items.sku = tags.sku").await;
    assert!(
        !joined
            .columns
            .iter()
            .any(|c| c == "id" || c.ends_with(".id")),
        "{:?}",
        joined.columns
    );
    assert_eq!(joined.rows.len(), 1);

    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("BEGIN");
    session
        .execute_sql("INSERT INTO items (sku, qty) VALUES ('tx1', 7)", &[])
        .await
        .expect("staged insert");
    let tx_pt = session
        .execute_sql("SELECT * FROM items WHERE sku = 'tx1'", &[])
        .await
        .expect("staged point get");
    assert_eq!(tx_pt.columns, ["sku", "document"]);
    assert_eq!(tx_pt.rows.len(), 1);
    let tx_star = session
        .execute_sql(
            "SELECT *, qty + 1 AS next FROM items WHERE sku = 'tx1'",
            &[],
        )
        .await
        .expect("staged star expr");
    assert!(
        !tx_star.columns.iter().any(|c| c == "id"),
        "{:?}",
        tx_star.columns
    );
    assert!(tx_star.columns.iter().any(|c| c == "sku"));
    session.execute_sql("COMMIT", &[]).await.expect("COMMIT");

    db.shutdown().await;
}

#[tokio::test]
async fn explicit_id_primary_key_differs_from_undeclared_auto_generation() {
    let db = open().await;
    exec(
        &db,
        "CREATE COLLECTION strict_id (id TEXT PRIMARY KEY, qty INT)",
    )
    .await;
    exec(&db, "CREATE COLLECTION open_id").await;
    exec(
        &db,
        "CREATE COLLECTION default_id (id TEXT PRIMARY KEY DEFAULT 'd0', qty INT)",
    )
    .await;

    assert_eq!(
        fail(&db, "INSERT INTO strict_id (qty) VALUES (1)")
            .await
            .code(),
        ErrorCode::BAD_REQUEST
    );
    assert_eq!(
        fail(&db, "INSERT INTO strict_id (id, qty) VALUES (NULL, 1)")
            .await
            .code(),
        ErrorCode::BAD_REQUEST
    );

    let err = db
        .document_put("strict_id", doc_with("", &[("qty", Value::Integer(1))]))
        .await
        .expect_err("declared id TEXT PRIMARY KEY must refuse empty id + absent field");
    assert_eq!(err.code(), ErrorCode::BAD_REQUEST);

    let explicit = exec(
        &db,
        "INSERT INTO strict_id (id, qty) VALUES ('k1', 2) RETURNING *",
    )
    .await;
    assert_eq!(explicit.rows.len(), 1);

    let def_row = exec(&db, "INSERT INTO default_id (qty) VALUES (9) RETURNING *").await;
    let id_col = def_row
        .columns
        .iter()
        .position(|c| c == "id")
        .expect("id column");
    assert_eq!(def_row.rows[0][id_col], Value::String("d0".into()));

    let gen_row = exec(&db, "INSERT INTO open_id (qty) VALUES (3) RETURNING *").await;
    let open_id_col = gen_row
        .columns
        .iter()
        .position(|c| c == "id")
        .expect("id column");
    let Value::String(generated) = &gen_row.rows[0][open_id_col] else {
        panic!("generated id");
    };
    assert!(generated.starts_with("gen-"), "{generated}");

    db.document_put("open_id", doc_with("", &[("qty", Value::Integer(4))]))
        .await
        .expect("undeclared collection generates uuid");
    assert_eq!(exec(&db, "SELECT * FROM open_id").await.rows.len(), 2);

    db.shutdown().await;
}

#[tokio::test]
async fn upsert_update_delete_pk_immutability_and_set_writes() {
    let db = open().await;
    exec(
        &db,
        "CREATE COLLECTION items (sku TEXT PRIMARY KEY, qty INT)",
    )
    .await;
    exec(&db, "CREATE COLLECTION src (sku TEXT PRIMARY KEY, qty INT)").await;
    exec(
        &db,
        "CREATE COLLECTION src_null (id TEXT PRIMARY KEY, sku TEXT, qty INT)",
    )
    .await;

    exec(
        &db,
        "INSERT INTO src (sku, qty) VALUES ('p1', 4), ('p2', 8)",
    )
    .await;
    exec(&db, "INSERT INTO items SELECT * FROM src WHERE sku = 'p1'").await;
    assert_eq!(
        exec(&db, "SELECT qty FROM items WHERE sku = 'p1'")
            .await
            .rows,
        vec![vec![Value::Integer(4)]]
    );

    exec(&db, "INSERT INTO src_null (id, qty) VALUES ('r1', 9)").await;
    exec(&db, "UPDATE src_null SET sku = NULL WHERE id = 'r1'").await;
    let ins_sel_null = fail(&db, "INSERT INTO items SELECT * FROM src_null").await;
    assert_constraint(&ins_sel_null, "not_null");

    exec(&db, "UPSERT INTO items (sku, qty) VALUES ('p1', 10)").await;
    exec(
        &db,
        "INSERT INTO items (sku, qty) VALUES ('p1', 5) \
         ON CONFLICT (sku) DO UPDATE SET qty = items.qty + EXCLUDED.qty",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT qty FROM items WHERE sku = 'p1'")
            .await
            .rows,
        vec![vec![Value::Integer(15)]]
    );

    let conflict_change = fail(
        &db,
        "INSERT INTO items (sku, qty) VALUES ('p1', 1) ON CONFLICT (sku) DO UPDATE SET sku = 'p9'",
    )
    .await;
    assert_eq!(conflict_change.code(), ErrorCode::SQL_NOT_ENABLED);

    exec(
        &db,
        "INSERT INTO items (sku, qty) VALUES ('p1', 1) \
         ON CONFLICT (sku) DO UPDATE SET sku = 'p1', qty = 20",
    )
    .await;

    for sql in [
        "UPDATE items SET sku = 'p9' WHERE sku = 'p1'",
        "UPDATE items SET sku = 'p9'",
    ] {
        assert_eq!(fail(&db, sql).await.code(), ErrorCode::BAD_REQUEST, "{sql}");
    }
    exec(
        &db,
        "UPDATE items SET sku = 'p1', qty = 22 WHERE sku = 'p1'",
    )
    .await;

    exec(
        &db,
        "UPDATE items SET qty = items.qty + s.qty FROM src AS s WHERE items.sku = s.sku",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT qty FROM items WHERE sku = 'p1'")
            .await
            .rows,
        vec![vec![Value::Integer(26)]]
    );

    exec(
        &db,
        "MERGE INTO items AS t USING src AS s ON t.sku = s.sku \
         WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty \
         WHEN NOT MATCHED THEN INSERT (sku, qty) VALUES (s.sku, s.qty)",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT sku, qty FROM items ORDER BY sku")
            .await
            .rows,
        vec![
            vec![Value::String("p1".into()), Value::Integer(30)],
            vec![Value::String("p2".into()), Value::Integer(8)],
        ]
    );

    let merge_change = fail(
        &db,
        "MERGE INTO items AS t USING src AS s ON t.sku = s.sku \
         WHEN MATCHED THEN UPDATE SET sku = 'p99'",
    )
    .await;
    assert_eq!(merge_change.code(), ErrorCode::BAD_REQUEST);

    let deleted = exec(&db, "DELETE FROM items WHERE sku = 'p1' RETURNING *").await;
    assert!(
        !deleted.columns.iter().any(|c| c == "id"),
        "{:?}",
        deleted.columns
    );
    assert_eq!(deleted.rows_affected, 1);
    assert!(
        exec(&db, "SELECT * FROM items WHERE sku = 'p1'")
            .await
            .rows
            .is_empty()
    );

    db.shutdown().await;
}

#[tokio::test]
async fn bitemporal_schemaless_custom_pk_reads_writes_and_history() {
    let db = open().await;
    exec(
        &db,
        "CREATE COLLECTION items_bt (sku TEXT PRIMARY KEY, qty INT) WITH (bitemporal=true)",
    )
    .await;

    let ins = exec(
        &db,
        "INSERT INTO items_bt (sku, qty) VALUES ('b1', 10), (77, 20) RETURNING *",
    )
    .await;
    assert!(!ins.columns.iter().any(|c| c == "id"), "{:?}", ins.columns);
    assert_eq!(ins.rows.len(), 2);

    let pt = exec(&db, "SELECT * FROM items_bt WHERE sku = 'b1'").await;
    assert_eq!(pt.columns, ["sku", "document"]);
    assert_eq!(pt.rows.len(), 1);
    assert!(
        exec(&db, "SELECT * FROM items_bt WHERE id = 'b1'")
            .await
            .rows
            .is_empty()
    );

    let expr = exec(
        &db,
        "SELECT *, qty + 1 AS next FROM items_bt WHERE sku = 77",
    )
    .await;
    assert!(
        !expr.columns.iter().any(|c| c == "id"),
        "{:?}",
        expr.columns
    );
    let next_idx = expr.columns.iter().position(|c| c == "next").expect("next");
    assert_eq!(expr.rows[0][next_idx], Value::Integer(21));

    let bad_upd = fail(&db, "UPDATE items_bt SET sku = 'b2' WHERE sku = 'b1'").await;
    assert_eq!(bad_upd.code(), ErrorCode::BAD_REQUEST);
    exec(&db, "UPDATE items_bt SET qty = 99 WHERE sku = 'b1'").await;

    let hist = exec(
        &db,
        "SELECT * FROM items_bt FOR SYSTEM_TIME AS OF 9999999999999 ORDER BY sku",
    )
    .await;
    assert_eq!(hist.columns, ["sku", "document"]);
    assert_eq!(hist.rows.len(), 2);

    exec(&db, "DELETE FROM items_bt WHERE sku = 77").await;
    assert_eq!(exec(&db, "SELECT * FROM items_bt").await.rows.len(), 1);

    db.shutdown().await;
}

#[tokio::test]
async fn document_put_ndjson_and_csv_import_honor_declared_pk() {
    let db = open().await;
    exec(
        &db,
        "CREATE COLLECTION api_items (sku TEXT PRIMARY KEY, qty INT)",
    )
    .await;

    db.document_put(
        "api_items",
        doc_with(
            "",
            &[
                ("sku", Value::String("a1".into())),
                ("qty", Value::Integer(3)),
            ],
        ),
    )
    .await
    .expect("put from field");
    let got = db
        .document_get("api_items", "a1")
        .await
        .unwrap()
        .expect("present");
    assert_eq!(got.fields.get("sku"), Some(&Value::String("a1".into())));
    assert!(!got.fields.contains_key("id"));

    db.document_put(
        "api_items",
        doc_with(
            "",
            &[("sku", Value::Integer(42)), ("qty", Value::Integer(9))],
        ),
    )
    .await
    .expect("put int pk");
    assert_eq!(
        exec(&db, "SELECT * FROM api_items WHERE sku = 42")
            .await
            .rows
            .len(),
        1
    );

    db.document_put("api_items", doc_with("a2", &[("qty", Value::Integer(5))]))
        .await
        .expect("put backfills pk");
    let got2 = db
        .document_get("api_items", "a2")
        .await
        .unwrap()
        .expect("present");
    assert_eq!(got2.fields.get("sku"), Some(&Value::String("a2".into())));
    assert!(!got2.fields.contains_key("id"));

    for bad in [
        doc_with("", &[("qty", Value::Integer(1))]),
        doc_with("", &[("sku", Value::Null)]),
        doc_with("a3", &[("sku", Value::String("other".into()))]),
    ] {
        assert!(db.document_put("api_items", bad).await.is_err());
    }

    let n = db
        .copy_from_ndjson(
            "api_items",
            "{\"sku\":\"n1\",\"qty\":11}\n{\"sku\":77,\"qty\":12}\n",
        )
        .await
        .expect("ndjson import");
    assert_eq!(n, 2);
    assert!(
        db.copy_from_ndjson("api_items", "{\"qty\":1}\n")
            .await
            .is_err()
    );
    assert!(
        db.copy_from_ndjson("api_items", "{\"sku\":null,\"qty\":1}\n")
            .await
            .is_err()
    );
    let n77 = db
        .document_get("api_items", "77")
        .await
        .unwrap()
        .expect("77 stored");
    assert_eq!(n77.fields.get("sku"), Some(&Value::Integer(77)));
    assert!(!n77.fields.contains_key("id"));

    assert_eq!(
        db.copy_from_csv("api_items", "sku,qty\nc1,1\nc2,2\n")
            .await
            .expect("csv text pk"),
        2
    );
    assert_eq!(
        db.copy_from_csv("api_items", "sku,qty\n88,3\n89,4\n")
            .await
            .expect("csv int pk"),
        2
    );
    assert!(db.copy_from_csv("api_items", "qty\n10\n").await.is_err());
    let c1 = db
        .document_get("api_items", "c1")
        .await
        .unwrap()
        .expect("c1 stored");
    assert_eq!(c1.fields.get("sku"), Some(&Value::String("c1".into())));
    assert!(!c1.fields.contains_key("id"));
    let row88 = db
        .document_get("api_items", "88")
        .await
        .unwrap()
        .expect("88 stored");
    assert_eq!(row88.fields.get("sku"), Some(&Value::Integer(88)));
    assert!(!row88.fields.contains_key("id"));

    db.shutdown().await;
}
