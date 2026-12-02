// SPDX-License-Identifier: Apache-2.0

use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::OPEN_UPPER;
use nodedb_types::value::Value;

use super::support::{array_schema, doc_with, node, place_doc, sql};

pub async fn seed_c1(db: &NodeDbLite<PagedbStorageMem>) {
    sql(db, "CREATE COLLECTION docs").await;
    db.document_put("docs", doc_with("d1", "title", Value::String("c1".into())))
        .await
        .expect("doc c1");
    sql(db, "CREATE COLLECTION bdocs WITH (bitemporal=true)").await;
    db.document_put("bdocs", doc_with("bd1", "v", Value::Integer(10)))
        .await
        .expect("bdoc c1");

    sql(
        db,
        "CREATE COLLECTION strict_tbl (id TEXT NOT NULL PRIMARY KEY, v BIGINT) WITH storage = 'strict'",
    )
    .await;
    sql(db, "INSERT INTO strict_tbl (id, v) VALUES ('s1', 100)").await;

    sql(
        db,
        "CREATE COLLECTION kv_col (k TEXT NOT NULL PRIMARY KEY, v TEXT) WITH storage = 'kv'",
    )
    .await;
    db.kv_put("kv_col", "k1", b"one").await.expect("kv c1");

    sql(
        db,
        "CREATE COLLECTION col_tbl (id BIGINT NOT NULL PRIMARY KEY, v BIGINT) WITH storage = 'columnar'",
    )
    .await;
    sql(db, "INSERT INTO col_tbl (id, v) VALUES (1, 10)").await;

    sql(
        db,
        "CREATE TIMESERIES COLLECTION ts_tbl (time TIMESTAMP NOT NULL, host TEXT, cpu FLOAT64) PARTITION BY TIME(1h)",
    )
    .await;
    sql(
        db,
        "INSERT INTO ts_tbl (time, host, cpu) VALUES ('2025-01-01 00:00:00', 'h1', 0.25)",
    )
    .await;

    let (p1, g1) = place_doc("p1", -0.12, 51.5);
    db.document_put("places", p1).await.expect("place doc c1");
    db.spatial_insert("places", "loc", "p1", &g1)
        .await
        .expect("spatial c1");

    db.vector_insert("vecs", "v1", &[1.0, 0.0, 0.0], None)
        .await
        .expect("vector c1");
    db.vector_insert_field("named_vecs", "title_vec", "nv1", &[1.0, 0.0], None)
        .await
        .expect("named vector c1");

    db.document_put(
        "articles",
        doc_with("a1", "body", Value::String("snapshot rust".into())),
    )
    .await
    .expect("fts c1");
    db.vector_insert("articles", "a1", &[1.0, 0.0], None)
        .await
        .expect("hybrid vec c1");

    db.document_put(
        "sp_docs",
        doc_with("sp1", "terms", Value::String("{1: 4.0}".into())),
    )
    .await
    .expect("sparse c1");

    db.graph_insert_edge("graph_col", &node("a"), &node("b"), "LINK", None)
        .await
        .expect("graph edge c1");
    db.vector_insert("graph_col", "a", &[1.0, 0.0], None)
        .await
        .expect("graph vec c1");

    db.create_array("grid", array_schema("grid"))
        .await
        .expect("create array");
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(1)],
        vec![CellValue::Int64(10)],
        100,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("array put c1");
}

pub async fn mutate_c2(db: &NodeDbLite<PagedbStorageMem>) {
    db.document_put("docs", doc_with("d1", "title", Value::String("c2".into())))
        .await
        .expect("doc c2");
    db.document_put(
        "docs",
        doc_with("d2", "title", Value::String("added".into())),
    )
    .await
    .expect("doc d2 c2");
    db.document_put("bdocs", doc_with("bd1", "v", Value::Integer(20)))
        .await
        .expect("bdoc c2");

    sql(db, "UPDATE strict_tbl SET v = 200 WHERE id = 's1'").await;
    sql(db, "INSERT INTO strict_tbl (id, v) VALUES ('s2', 300)").await;

    db.kv_put("kv_col", "k1", b"two").await.expect("kv k1 c2");
    db.kv_put("kv_col", "k2", b"added").await.expect("kv k2 c2");

    sql(db, "UPDATE col_tbl SET v = 99 WHERE id = 1").await;
    sql(db, "INSERT INTO col_tbl (id, v) VALUES (2, 20)").await;

    sql(
        db,
        "INSERT INTO ts_tbl (time, host, cpu) VALUES ('2025-01-01 00:05:00', 'h2', 0.75)",
    )
    .await;

    let (p2, g2) = place_doc("p2", -0.11, 51.51);
    db.document_put("places", p2).await.expect("place doc c2");
    db.spatial_insert("places", "loc", "p2", &g2)
        .await
        .expect("spatial c2");

    db.vector_insert("vecs", "v2", &[1.0, 0.0, 0.0], None)
        .await
        .expect("vector v2 c2");
    db.vector_delete("vecs", "v1").await.expect("vector del c2");
    db.vector_insert_field("named_vecs", "title_vec", "nv2", &[1.0, 0.0], None)
        .await
        .expect("named vector c2");

    db.document_put(
        "articles",
        doc_with("a2", "body", Value::String("snapshot rust later".into())),
    )
    .await
    .expect("fts c2");
    db.vector_insert("articles", "a2", &[0.9, 0.1], None)
        .await
        .expect("hybrid vec c2");

    db.document_put(
        "sp_docs",
        doc_with("sp2", "terms", Value::String("{1: 9.0}".into())),
    )
    .await
    .expect("sparse c2");

    db.graph_insert_edge("graph_col", &node("b"), &node("c"), "LINK", None)
        .await
        .expect("graph edge c2");

    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(1)],
        vec![CellValue::Int64(99)],
        200,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("array overwrite c2");
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(2)],
        vec![CellValue::Int64(20)],
        200,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("array add c2");
    db.array_flush("grid").await.expect("array flush c2");

    db.flush().await.expect("flush c2");
    let outcome = db.compact().await.expect("compact while snapshot pinned");
    assert!(outcome.declined_readers_pinned);
}
