// SPDX-License-Identifier: Apache-2.0

use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::{GraphRagParams, HybridSearchParams, NodeDbLite, PagedbStorageMem, ReadSnapshot};
use nodedb_types::graph::Direction;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use super::seed_and_mutate::{mutate_c2, seed_c1};
use super::support::{node, open_mem, sql};

const SPATIAL_SQL: &str = "SELECT id FROM places \
    WHERE ST_DWithin(loc, '{\"type\":\"Point\",\"coordinates\":[-0.1,51.5]}', 50000) ORDER BY id";

async fn assert_c1_snapshot(snap: &ReadSnapshot<'_, PagedbStorageMem>) {
    assert_eq!(
        snap.document_get("docs", "d1")
            .await
            .expect("snap doc")
            .expect("d1 exists")
            .get("title"),
        Some(&Value::String("c1".into()))
    );
    assert!(
        snap.document_get("docs", "d2")
            .await
            .expect("snap d2")
            .is_none()
    );
    assert_eq!(
        snap.document_get_as_of("bdocs", "bd1", None, None)
            .await
            .expect("snap bdoc")
            .expect("bd1 exists")
            .get("v"),
        Some(&Value::Integer(10))
    );
    assert_eq!(
        snap.execute_sql("SELECT id, v FROM strict_tbl ORDER BY id", &[])
            .await
            .expect("snap strict")
            .rows,
        vec![vec![Value::String("s1".into()), Value::Integer(100)]]
    );
    assert_eq!(
        snap.kv_get("kv_col", "k1").await.expect("snap kv k1"),
        Some(b"one".to_vec())
    );
    assert!(
        snap.kv_get("kv_col", "k2")
            .await
            .expect("snap kv k2")
            .is_none()
    );
    assert_eq!(
        snap.execute_sql("SELECT id, v FROM col_tbl ORDER BY id", &[])
            .await
            .expect("snap columnar")
            .rows,
        vec![vec![Value::Integer(1), Value::Integer(10)]]
    );
    assert_eq!(
        snap.execute_sql("SELECT host FROM ts_tbl ORDER BY host", &[])
            .await
            .expect("snap ts")
            .rows,
        vec![vec![Value::String("h1".into())]]
    );
    assert_eq!(
        snap.execute_sql(SPATIAL_SQL, &[])
            .await
            .expect("snap spatial")
            .rows,
        vec![vec![Value::String("p1".into())]]
    );

    let vec_hits = snap
        .vector_search("vecs", &[1.0, 0.0, 0.0], 5, None, None)
        .await
        .expect("snap vector_search");
    assert_eq!(
        vec_hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["v1"]
    );
    let named_hits = snap
        .vector_search_field("named_vecs", "title_vec", &[1.0, 0.0], 5, None)
        .await
        .expect("snap vector_search_field");
    assert_eq!(
        named_hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["nv1"]
    );

    let fts_hits = snap
        .text_search(
            "articles",
            "body",
            "rust",
            5,
            TextSearchParams::default(),
            None,
        )
        .await
        .expect("snap text_search");
    assert_eq!(
        fts_hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["a1"]
    );
    let hybrid_hits = snap
        .hybrid_search(&HybridSearchParams {
            collection: "articles",
            query_embedding: &[1.0, 0.0],
            query_text: "rust",
            text_field: "body",
            vector_k: 5,
            text_k: 5,
            top_k: 5,
            ..Default::default()
        })
        .await
        .expect("snap hybrid_search");
    assert_eq!(
        hybrid_hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a1"]
    );

    let sparse_rows = snap
        .execute_sql(
            "SELECT id FROM sp_docs ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 5",
            &[],
        )
        .await
        .expect("snap sparse")
        .rows;
    let sparse_ids: Vec<&Value> = sparse_rows.iter().map(|r| &r[0]).collect();
    assert_eq!(sparse_ids, vec![&Value::String("sp1".into())]);

    assert_eq!(
        snap.graph_traverse("graph_col", &node("a"), 3, Direction::Out, None)
            .await
            .expect("snap graph_traverse")
            .edges
            .len(),
        1
    );
    assert_eq!(
        snap.graph_stats(Some("graph_col"), None)
            .await
            .expect("snap graph_stats")[0]
            .edge_count,
        1
    );
    assert_eq!(
        snap.graph_pagerank("graph_col", None, None, None)
            .await
            .expect("snap graph_pagerank")
            .len(),
        2
    );
    assert!(
        snap.graph_shortest_path("graph_col", &node("a"), &node("c"), 4, None)
            .await
            .expect("snap graph_shortest_path")
            .is_none()
    );
    assert_eq!(
        snap.graph_rag_search(&GraphRagParams {
            collection: "graph_col",
            query: &[1.0, 0.0],
            vector_k: 2,
            graph_depth: 2,
            top_k: 5,
            ..Default::default()
        })
        .await
        .expect("snap graph_rag_search")
        .len(),
        2
    );

    let c1 = snap
        .array_read_coord("grid", &[CoordValue::Int64(1)], None)
        .await
        .expect("snap array coord")
        .expect("coord (1) exists");
    assert_eq!(c1.attrs, vec![CellValue::Int64(10)]);
    assert!(
        snap.array_read_coord("grid", &[CoordValue::Int64(2)], None)
            .await
            .expect("snap array coord 2")
            .is_none()
    );
    assert_eq!(
        snap.array_slice("grid", vec![None], None)
            .await
            .expect("snap array_slice")
            .len(),
        1
    );
}

async fn assert_c2_live(db: &NodeDbLite<PagedbStorageMem>) {
    assert_eq!(
        db.document_get("docs", "d1")
            .await
            .expect("live d1")
            .expect("d1 exists")
            .get("title"),
        Some(&Value::String("c2".into()))
    );
    assert!(
        db.document_get("docs", "d2")
            .await
            .expect("live d2")
            .is_some()
    );
    assert_eq!(
        db.document_get_as_of("bdocs", "bd1", None, None)
            .await
            .expect("live bdoc")
            .expect("bd1 exists")
            .get("v"),
        Some(&Value::Integer(20))
    );
    assert_eq!(
        sql(db, "SELECT id, v FROM strict_tbl ORDER BY id")
            .await
            .rows,
        vec![
            vec![Value::String("s1".into()), Value::Integer(200)],
            vec![Value::String("s2".into()), Value::Integer(300)],
        ]
    );
    assert_eq!(
        db.kv_get("kv_col", "k1").await.expect("live kv k1"),
        Some(b"two".to_vec())
    );
    assert_eq!(
        db.kv_get("kv_col", "k2").await.expect("live kv k2"),
        Some(b"added".to_vec())
    );
    assert_eq!(
        sql(db, "SELECT id, v FROM col_tbl ORDER BY id").await.rows,
        vec![
            vec![Value::Integer(1), Value::Integer(99)],
            vec![Value::Integer(2), Value::Integer(20)],
        ]
    );
    assert_eq!(
        sql(db, "SELECT host FROM ts_tbl ORDER BY host")
            .await
            .rows
            .len(),
        2
    );
    assert_eq!(sql(db, SPATIAL_SQL).await.rows.len(), 2);
    assert_eq!(
        db.vector_search("vecs", &[1.0, 0.0, 0.0], 5, None, None)
            .await
            .expect("live vec")
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["v2"]
    );
    assert_eq!(
        db.vector_search_field("named_vecs", "title_vec", &[1.0, 0.0], 5, None)
            .await
            .expect("live named vec")
            .len(),
        2
    );
    assert_eq!(
        db.text_search(
            "articles",
            "body",
            "rust",
            5,
            TextSearchParams::default(),
            None
        )
        .await
        .expect("live fts")
        .len(),
        2
    );
    assert_eq!(
        db.hybrid_search(&HybridSearchParams {
            collection: "articles",
            query_embedding: &[1.0, 0.0],
            query_text: "rust",
            text_field: "body",
            vector_k: 5,
            text_k: 5,
            top_k: 5,
            ..Default::default()
        })
        .await
        .expect("live hybrid")
        .len(),
        2
    );
    let live_sparse_rows = sql(
        db,
        "SELECT id FROM sp_docs ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 5",
    )
    .await
    .rows;
    let live_sparse_ids: Vec<&Value> = live_sparse_rows.iter().map(|r| &r[0]).collect();
    assert_eq!(
        live_sparse_ids,
        vec![&Value::String("sp2".into()), &Value::String("sp1".into())]
    );
    assert_eq!(
        db.graph_traverse("graph_col", &node("a"), 3, Direction::Out, None)
            .await
            .expect("live traverse")
            .edges
            .len(),
        2
    );
    assert_eq!(
        db.graph_stats(Some("graph_col"), None)
            .await
            .expect("live gstats")[0]
            .edge_count,
        2
    );
    assert_eq!(
        db.graph_pagerank("graph_col", None, None, None)
            .await
            .expect("live pr")
            .len(),
        3
    );
    assert_eq!(
        db.graph_shortest_path("graph_col", &node("a"), &node("c"), 4, None)
            .await
            .expect("live path"),
        Some(vec![node("a"), node("b"), node("c")])
    );
    assert_eq!(
        db.graph_rag_search(&GraphRagParams {
            collection: "graph_col",
            query: &[1.0, 0.0],
            vector_k: 2,
            graph_depth: 2,
            top_k: 5,
            ..Default::default()
        })
        .await
        .expect("live rag")
        .len(),
        3
    );
    assert_eq!(
        db.array_read_coord("grid", &[CoordValue::Int64(1)], None)
            .await
            .expect("live array 1")
            .expect("coord 1")
            .attrs,
        vec![CellValue::Int64(99)]
    );
    assert_eq!(
        db.array_read_coord("grid", &[CoordValue::Int64(2)], None)
            .await
            .expect("live array 2")
            .expect("coord 2")
            .attrs,
        vec![CellValue::Int64(20)]
    );
    assert_eq!(
        db.array_slice("grid", vec![None], None)
            .await
            .expect("live slice")
            .len(),
        2
    );
}

#[tokio::test]
async fn read_snapshot_isolates_all_engines_and_rejects_sql_writes() {
    let db = open_mem().await;
    seed_c1(&db).await;

    let snap = db.read_snapshot().await.expect("capture C1 snapshot");
    mutate_c2(&db).await;

    assert_c1_snapshot(&snap).await;
    assert_c2_live(&db).await;

    for write_sql in [
        "INSERT INTO docs (id, title) VALUES ('x', 'nope')",
        "UPDATE strict_tbl SET v = 0 WHERE id = 's1'",
        "DELETE FROM col_tbl WHERE id = 1",
        "CREATE COLLECTION temp_col",
        "DROP COLLECTION docs",
    ] {
        assert!(
            snap.execute_sql(write_sql, &[]).await.is_err(),
            "{write_sql} must fail on ReadSnapshot"
        );
    }
}
