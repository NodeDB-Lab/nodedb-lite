// SPDX-License-Identifier: Apache-2.0

//! Equality joins match rows as a WHERE `=` compares them, as on Origin.
//!
//! Schemaless fields carry no plan-time type, so the runtime comparison
//! decides. Text that reads as a number equals that number: `'5' = 5` and
//! `'5.0' = 5`. Two strings compare as text: `'5' <> '5.0'`. A pair of kinds
//! with no order, such as a number and a bool, is UNKNOWN: `NOT IN` drops the
//! row, as a NULL in the set does.
//!
//! The cases cover an inner join, `IN`, `EXISTS`, `NOT EXISTS`, `NOT IN`,
//! `UPDATE ... FROM`, and `MERGE`. Two source rows with equal join keys fail
//! `UPDATE ... FROM` and `MERGE` with `BAD_REQUEST` and change no row.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_join_match_rule

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::ErrorCode;
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec_all(db: &Db, statements: &[&str]) {
    for statement in statements {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// A cell as PostgreSQL's text form. NULL reads as "".
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Bool(true) => "t".into(),
        Value::Bool(false) => "f".into(),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Decimal(d) => d.to_string(),
        Value::String(s) | Value::Uuid(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// The rows `query` returns, each as its cell texts.
async fn rows(db: &Db, query: &str) -> Vec<Vec<String>> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

/// The first cell of every row `query` returns.
async fn ids(db: &Db, query: &str) -> Vec<String> {
    rows(db, query)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn names(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

/// `jm_l` holds `'5'`, `5`, `5.0`, `'5.0'` and `'abc'`. The other
/// collections are the sets the cases join against.
async fn seeded() -> Db {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION jm_l WITH (engine='document_schemaless')",
            "INSERT INTO jm_l (id, k) VALUES ('l1', '5')",
            "INSERT INTO jm_l (id, k) VALUES ('l2', 5)",
            "INSERT INTO jm_l (id, k) VALUES ('l3', 5.0)",
            "INSERT INTO jm_l (id, k) VALUES ('l4', '5.0')",
            "INSERT INTO jm_l (id, k) VALUES ('l5', 'abc')",
            "CREATE COLLECTION jm_r WITH (engine='document_schemaless')",
            "INSERT INTO jm_r (id, k) VALUES ('r1', '5')",
            "INSERT INTO jm_r (id, k) VALUES ('r2', 5)",
            "INSERT INTO jm_r (id, k) VALUES ('r3', 'abc')",
            "CREATE COLLECTION jm_set WITH (engine='document_schemaless')",
            "INSERT INTO jm_set (id, k) VALUES ('s1', '5.0')",
            "CREATE COLLECTION jm_num WITH (engine='document_schemaless')",
            "INSERT INTO jm_num (id, k) VALUES ('n1', 7)",
            "CREATE COLLECTION jm_bool WITH (engine='document_schemaless')",
            "INSERT INTO jm_bool (id, k) VALUES ('b1', true)",
        ],
    )
    .await;
    db
}

/// `jm_t` holds `5`, `'abc'` and `'5.0'`, each with `note = 'none'`.
/// `jm_src` holds one row per `(id, k)` in `sources`, each with `v = 'hit'`.
async fn seeded_update(sources: &[(&str, &str)]) -> Db {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION jm_t WITH (engine='document_schemaless')",
            "INSERT INTO jm_t (id, k, note) VALUES ('t1', 5, 'none')",
            "INSERT INTO jm_t (id, k, note) VALUES ('t2', 'abc', 'none')",
            "INSERT INTO jm_t (id, k, note) VALUES ('t3', '5.0', 'none')",
            "CREATE COLLECTION jm_src WITH (engine='document_schemaless')",
        ],
    )
    .await;
    for (id, k) in sources {
        let insert = format!("INSERT INTO jm_src (id, k, v) VALUES ('{id}', {k}, 'hit')");
        exec_all(&db, &[insert.as_str()]).await;
    }
    db
}

#[tokio::test]
async fn an_inner_join_pairs_rows_by_where_equality() {
    let db = seeded().await;
    let sql = "SELECT jm_l.id, jm_r.id FROM jm_l JOIN jm_r ON jm_l.k = jm_r.k \
               ORDER BY jm_l.id, jm_r.id";
    let pairs = |list: &[(&str, &str)]| -> Vec<Vec<String>> {
        list.iter()
            .map(|(l, r)| vec![l.to_string(), r.to_string()])
            .collect()
    };
    // `5` and `5.0` equal `'5'` and `5`. `'5.0'` equals `5` but not `'5'`.
    assert_eq!(
        rows(&db, sql).await,
        pairs(&[
            ("l1", "r1"),
            ("l1", "r2"),
            ("l2", "r1"),
            ("l2", "r2"),
            ("l3", "r1"),
            ("l3", "r2"),
            ("l4", "r2"),
            ("l5", "r3"),
        ]),
        "{sql}"
    );
}

#[tokio::test]
async fn in_and_exists_match_by_where_equality() {
    let db = seeded().await;
    let sql = "SELECT id FROM jm_l WHERE k IN (SELECT k FROM jm_set) ORDER BY id";
    assert_eq!(ids(&db, sql).await, names(&["l2", "l3", "l4"]), "{sql}");
    let sql = "SELECT id FROM jm_l WHERE EXISTS \
               (SELECT 1 FROM jm_set s WHERE s.k = jm_l.k) ORDER BY id";
    assert_eq!(ids(&db, sql).await, names(&["l2", "l3", "l4"]), "{sql}");
    let sql = "SELECT id FROM jm_l WHERE NOT EXISTS \
               (SELECT 1 FROM jm_set s WHERE s.k = jm_l.k) ORDER BY id";
    assert_eq!(ids(&db, sql).await, names(&["l1", "l5"]), "{sql}");
}

#[tokio::test]
async fn not_in_drops_a_row_an_incomparable_set_value_makes_unknown() {
    let db = seeded().await;
    let sql = "SELECT id FROM jm_l WHERE k NOT IN (SELECT k FROM jm_set) ORDER BY id";
    assert_eq!(ids(&db, sql).await, names(&["l1", "l5"]), "{sql}");
    // `'abc' <> 7` has no order, so `'abc' NOT IN (7)` is UNKNOWN.
    let sql = "SELECT id FROM jm_l WHERE k NOT IN (SELECT k FROM jm_num) ORDER BY id";
    assert_eq!(
        ids(&db, sql).await,
        names(&["l1", "l2", "l3", "l4"]),
        "{sql}"
    );
    // No value of `jm_l` compares with `true`.
    let sql = "SELECT id FROM jm_l WHERE k NOT IN (SELECT k FROM jm_bool) ORDER BY id";
    assert!(ids(&db, sql).await.is_empty(), "{sql}");
}

#[tokio::test]
async fn update_from_matches_by_where_equality() {
    let db = seeded_update(&[("x1", "'5'")]).await;
    exec_all(
        &db,
        &["UPDATE jm_t SET note = jm_src.v FROM jm_src WHERE jm_t.k = jm_src.k"],
    )
    .await;
    // `5 = '5'` holds. `'5.0' = '5'` compares text and fails.
    let sql = "SELECT id FROM jm_t WHERE note = 'hit' ORDER BY id";
    assert_eq!(ids(&db, sql).await, names(&["t1"]), "{sql}");
}

#[tokio::test]
async fn merge_matches_by_where_equality() {
    let db = seeded_update(&[("x1", "'5'")]).await;
    exec_all(
        &db,
        &[
            "MERGE INTO jm_t AS t USING (SELECT id, k, v FROM jm_src) AS s ON t.k = s.k \
           WHEN MATCHED THEN UPDATE SET note = s.v",
        ],
    )
    .await;
    let sql = "SELECT id FROM jm_t WHERE note = 'hit' ORDER BY id";
    assert_eq!(ids(&db, sql).await, names(&["t1"]), "{sql}");
}

/// `'5'` and `5` are equal join keys, so the source holds a duplicate. Each
/// statement fails before it writes, and every note stays `'none'`.
#[tokio::test]
async fn equal_source_keys_fail_update_from_and_merge() {
    let db = seeded_update(&[("x1", "'5'"), ("x2", "5")]).await;
    for (statement, sql) in [
        (
            "UPDATE ... FROM",
            "UPDATE jm_t SET note = jm_src.v FROM jm_src WHERE jm_t.k = jm_src.k",
        ),
        (
            "MERGE",
            "MERGE INTO jm_t AS t USING (SELECT id, k, v FROM jm_src) AS s ON t.k = s.k \
             WHEN MATCHED THEN UPDATE SET note = s.v",
        ),
    ] {
        let error = db
            .execute_sql(sql, &[])
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql}: the statement must fail"));
        let message = error.message().to_string();
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{sql}: {message}");
        assert!(message.contains(statement), "{sql}: {message}");
        assert!(
            message.contains("more than one row of source"),
            "{sql}: {message}"
        );
        let unchanged = "SELECT id FROM jm_t WHERE note = 'none' ORDER BY id";
        assert_eq!(
            ids(&db, unchanged).await,
            names(&["t1", "t2", "t3"]),
            "{sql}"
        );
    }
}
