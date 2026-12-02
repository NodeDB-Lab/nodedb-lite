// SPDX-License-Identifier: Apache-2.0

//! LATERAL inside a FROM clause that mixes comma items and explicit joins.
//!
//! Covers a comma LATERAL beside a JOIN, a LATERAL correlated to a second
//! outer relation, a join after a LATERAL, the references PostgreSQL
//! refuses inside a comma item, a RIGHT JOIN inside a comma item, a star
//! over a LATERAL whose outer side is a join, and a star over a join whose
//! side is a LATERAL.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

/// `lmf_users (id, name)`, `lmf_orders (k, cust_id, amount)` and
/// `lmf_tags (t, user_id, tag)`.
async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION lmf_users (id TEXT PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION lmf_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION lmf_tags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO lmf_users (id, name) VALUES ('u1', 'ann')",
        "INSERT INTO lmf_users (id, name) VALUES ('u2', 'bob')",
        "INSERT INTO lmf_users (id, name) VALUES ('u3', 'cy')",
        "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
        "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
        "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
        "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
        "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
        "INSERT INTO lmf_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
        "INSERT INTO lmf_tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
    ] {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    db
}

/// One cell as text. NULL reads as the empty string.
fn cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Integer(n) => n.to_string(),
        other => format!("{other:?}"),
    }
}

/// The rows `sql` returns, each cell as text, in result order.
async fn rows(db: &Db, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    result
        .rows
        .iter()
        .map(|row| row.iter().map(cell).collect())
        .collect()
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// The error `sql` fails with.
async fn refusal(db: &Db, sql: &str) -> NodeDbError {
    match db.execute_sql(sql, &[]).await {
        Ok(result) => panic!("{sql}: expected a refusal, got {:?}", result.rows),
        Err(error) => error,
    }
}

const TOP_2: &str = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";
const TOP_1: &str = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 1) x";

/// `head` followed by `lateral` in both spellings: a comma item, and
/// `JOIN ... ON true`.
fn both_spellings(head: &str, lateral: &str, tail: &str) -> [String; 2] {
    [
        format!("{head}, {lateral} {tail}"),
        format!("{head} JOIN {lateral} ON true {tail}"),
    ]
}

#[tokio::test]
async fn a_lateral_after_a_join_reads_every_outer_relation() {
    let db = open().await;
    let head = "SELECT u.id, g.tag, x.amount FROM lmf_users u \
                JOIN lmf_tags g ON g.user_id = u.id";
    let four = vec![
        row(&["u1", "gold", "10"]),
        row(&["u1", "gold", "30"]),
        row(&["u2", "silver", "5"]),
        row(&["u2", "silver", "20"]),
    ];

    for sql in both_spellings(head, TOP_2, "ORDER BY u.id, x.amount") {
        assert_eq!(rows(&db, &sql).await, four, "{sql}");
    }

    // The correlation reads the second relation of the join.
    let by_tag = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = g.user_id \
                  ORDER BY o.amount DESC LIMIT 1) x";
    for sql in both_spellings(head, by_tag, "ORDER BY u.id") {
        assert_eq!(
            rows(&db, &sql).await,
            vec![row(&["u1", "gold", "30"]), row(&["u2", "silver", "20"])],
            "{sql}"
        );
    }

    // A non-equality correlation takes the loop shape.
    let greater = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id > u.id \
                   ORDER BY o.amount DESC LIMIT 1) x";
    for sql in both_spellings(head, greater, "ORDER BY u.id") {
        assert_eq!(
            rows(&db, &sql).await,
            vec![row(&["u1", "gold", "20"]), row(&["u2", "silver", "7"])],
            "{sql}"
        );
    }

    // An equality correlation with no LIMIT takes the hash join shape.
    let every = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id) x";
    for sql in both_spellings(head, every, "ORDER BY u.id, x.amount") {
        assert_eq!(rows(&db, &sql).await, four, "{sql}");
    }

    // The inner ORDER BY reads the second outer relation: gold users take
    // their smallest order, silver users their largest.
    let ranked = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id \
                  ORDER BY CASE WHEN g.tag = 'gold' THEN o.amount ELSE -o.amount END \
                  LIMIT 1) x";
    for sql in both_spellings(head, ranked, "ORDER BY u.id") {
        assert_eq!(
            rows(&db, &sql).await,
            vec![row(&["u1", "gold", "10"]), row(&["u2", "silver", "20"])],
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_lateral_after_a_left_join_reads_null_extended_rows() {
    let db = open().await;
    let head = "SELECT u.id, g.tag, x.amount FROM lmf_users u \
                LEFT JOIN lmf_tags g ON g.user_id = u.id";

    for sql in both_spellings(head, TOP_2, "ORDER BY u.id, x.amount") {
        assert_eq!(
            rows(&db, &sql).await,
            vec![
                row(&["u1", "gold", "10"]),
                row(&["u1", "gold", "30"]),
                row(&["u2", "silver", "5"]),
                row(&["u2", "silver", "20"]),
                row(&["u3", "", "7"]),
            ],
            "{sql}"
        );
    }

    // u3's tag row is NULL, so its correlation key matches no inner row. A
    // comma LATERAL is a cross join and drops the row.
    let by_tag = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = g.user_id \
                  ORDER BY o.amount DESC LIMIT 1) x";
    for sql in both_spellings(head, by_tag, "ORDER BY u.id") {
        assert_eq!(
            rows(&db, &sql).await,
            vec![row(&["u1", "gold", "30"]), row(&["u2", "silver", "20"])],
            "{sql}"
        );
    }
    // A LEFT LATERAL keeps it, null-extended.
    let left = format!("{head} LEFT JOIN {by_tag} ON true ORDER BY u.id");
    assert_eq!(
        rows(&db, &left).await,
        vec![
            row(&["u1", "gold", "30"]),
            row(&["u2", "silver", "20"]),
            row(&["u3", "", ""]),
        ],
        "{left}"
    );
}

#[tokio::test]
async fn a_join_after_a_lateral_reads_the_lateral_rows() {
    let db = open().await;
    let inner_rows = vec![
        row(&["u2", "20", "o2"]),
        row(&["u3", "7", "o1"]),
        row(&["u3", "7", "o2"]),
        row(&["u3", "7", "o3"]),
    ];

    // `TOP_1 JOIN lmf_orders c` is one comma item, and its ON reads only
    // `x` and `c`.
    for sql in [
        format!(
            "SELECT u.id, x.amount, c.k FROM lmf_users u, {TOP_1} \
             JOIN lmf_orders c ON c.amount > x.amount ORDER BY u.id, c.k"
        ),
        format!(
            "SELECT u.id, x.amount, c.k FROM lmf_users u JOIN {TOP_1} ON true \
             JOIN lmf_orders c ON c.amount > x.amount ORDER BY u.id, c.k"
        ),
    ] {
        assert_eq!(rows(&db, &sql).await, inner_rows, "{sql}");
    }

    let left = format!(
        "SELECT u.id, x.amount, c.k FROM lmf_users u, {TOP_1} \
         LEFT JOIN lmf_orders c ON c.amount > x.amount ORDER BY u.id, c.k"
    );
    let mut left_rows = vec![row(&["u1", "30", ""])];
    left_rows.extend(inner_rows);
    assert_eq!(rows(&db, &left).await, left_rows, "{left}");

    // An equality and a non-equality in one ON clause.
    let mixed = format!(
        "SELECT u.id, x.amount, g.tag FROM lmf_users u JOIN {TOP_1} ON true \
         JOIN lmf_tags g ON g.user_id = u.id AND x.amount > 25 ORDER BY u.id"
    );
    assert_eq!(
        rows(&db, &mixed).await,
        vec![row(&["u1", "30", "gold"])],
        "{mixed}"
    );
}

#[tokio::test]
async fn a_comma_item_reads_only_its_own_scope() {
    let db = open().await;

    // An ON clause inside a comma item reads `u` of another item: 42P01.
    let foreign_on = format!(
        "SELECT u.id, x.amount, g.tag FROM lmf_users u, {TOP_1} \
         JOIN lmf_tags g ON g.user_id = u.id AND x.amount > 25"
    );
    let error = refusal(&db, &foreign_on).await;
    assert_eq!(
        error.code(),
        ErrorCode::COLLECTION_NOT_FOUND,
        "{foreign_on}: {error}"
    );
    assert_eq!(
        error.message(),
        "invalid reference to FROM-clause entry for table \"u\"",
        "{foreign_on}"
    );

    // A bare ON column that only `u`, outside the item, has: 42703.
    let bare_on = format!(
        "SELECT u.id, x.amount, g.tag FROM lmf_users u, {TOP_1} \
         JOIN lmf_tags g ON g.user_id = x.amount AND name = 'ann'"
    );
    let error = refusal(&db, &bare_on).await;
    assert_eq!(
        error.code(),
        ErrorCode::UNDEFINED_COLUMN,
        "{bare_on}: {error}"
    );
    assert_eq!(
        error.message(),
        "column \"name\" does not exist",
        "{bare_on}"
    );

    // A LATERAL reads a later comma item: 42P01.
    let later = "SELECT u.id FROM lmf_users u, LATERAL (SELECT o.amount FROM lmf_orders o \
                 WHERE o.cust_id = g.user_id LIMIT 1) x, lmf_tags g";
    let error = refusal(&db, later).await;
    assert_eq!(
        error.code(),
        ErrorCode::COLLECTION_NOT_FOUND,
        "{later}: {error}"
    );
    assert_eq!(
        error.message(),
        "invalid reference to FROM-clause entry for table \"g\"",
        "{later}"
    );
}

#[tokio::test]
async fn a_right_join_inside_a_comma_item_joins_as_one_relation() {
    let db = open().await;

    // `lmf_tags g RIGHT JOIN lmf_users w` keeps every `w` row. The comma
    // crosses the whole item with each outer row.
    let sql = format!(
        "SELECT u.id, x.amount, w.id, g.tag FROM lmf_users u, {TOP_1}, \
         lmf_tags g RIGHT JOIN lmf_users w ON w.id = g.user_id \
         WHERE u.id = 'u1' ORDER BY w.id"
    );
    assert_eq!(
        rows(&db, &sql).await,
        vec![
            row(&["u1", "30", "u1", "gold"]),
            row(&["u1", "30", "u2", "silver"]),
            row(&["u1", "30", "u3", ""]),
        ],
        "{sql}"
    );

    // A LATERAL inside the item reads an earlier comma item. The item plans
    // as one nested join that no outer row drives: 0A000.
    let outside = format!("SELECT u.id FROM lmf_users u, {TOP_1} RIGHT JOIN lmf_tags g ON true");
    let error = refusal(&db, &outside).await;
    assert_eq!(
        error.code(),
        ErrorCode::SQL_NOT_ENABLED,
        "{outside}: {error}"
    );

    // The right side of a RIGHT join reads its left side: Origin's 42P10,
    // the bad-request class.
    let right_side = "SELECT u.id FROM lmf_users u, lmf_tags g RIGHT JOIN LATERAL \
                      (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = g.user_id) x ON true";
    let error = refusal(&db, right_side).await;
    assert_eq!(
        error.code(),
        ErrorCode::BAD_REQUEST,
        "{right_side}: {error}"
    );
}

#[tokio::test]
async fn a_star_over_a_lateral_after_a_join_lists_every_relation_in_declared_order() {
    let db = open().await;
    let result = db
        .execute_sql(
            &format!(
                "SELECT * FROM lmf_users u JOIN lmf_tags g ON g.user_id = u.id, {TOP_1} \
                 ORDER BY u.id"
            ),
            &[],
        )
        .await
        .unwrap_or_else(|e| panic!("star over a merged outer: {e}"));
    assert_eq!(
        result.columns,
        ["u.id", "u.name", "g.t", "g.user_id", "g.tag", "x.amount"]
            .map(str::to_string)
            .to_vec()
    );
    let cells: Vec<Vec<String>> = result
        .rows
        .iter()
        .map(|row| row.iter().map(cell).collect())
        .collect();
    assert_eq!(
        cells,
        vec![
            row(&["u1", "ann", "t1", "u1", "gold", "30"]),
            row(&["u2", "bob", "t2", "u2", "silver", "20"]),
        ]
    );
}

#[tokio::test]
async fn a_star_over_a_join_after_a_lateral_lists_every_relation_in_declared_order() {
    let db = open().await;
    // The LATERAL side lists its outer columns, then its SELECT list.
    let result = db
        .execute_sql(
            &format!(
                "SELECT * FROM lmf_users u JOIN {TOP_1} ON true \
                 JOIN lmf_tags g ON g.user_id = u.id ORDER BY u.id"
            ),
            &[],
        )
        .await
        .unwrap_or_else(|e| panic!("star over a join after a lateral: {e}"));
    assert_eq!(
        result.columns,
        ["u.id", "u.name", "x.amount", "g.t", "g.user_id", "g.tag"]
            .map(str::to_string)
            .to_vec()
    );
    let cells: Vec<Vec<String>> = result
        .rows
        .iter()
        .map(|row| row.iter().map(cell).collect())
        .collect();
    assert_eq!(
        cells,
        vec![
            row(&["u1", "ann", "30", "t1", "u1", "gold"]),
            row(&["u2", "bob", "20", "t2", "u2", "silver"]),
        ]
    );
}

#[tokio::test]
async fn a_join_after_an_empty_schemaless_lateral_returns_no_rows() {
    let db = open().await;
    for statement in [
        "CREATE COLLECTION lmf_people",
        "CREATE COLLECTION lmf_buys",
        "INSERT INTO lmf_people (id, name) VALUES ('p1', 'ann')",
        "INSERT INTO lmf_buys (id, buyer, total) VALUES ('b1', 'nobody', 4)",
    ] {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    // No buy matches `p1`, so the LATERAL emits no row, and its whole-row
    // inner side lists no key of `x`.
    let sql = "SELECT p.id, x.total, c.k FROM lmf_people p, LATERAL (SELECT * \
               FROM lmf_buys b WHERE b.buyer = p.id ORDER BY b.total DESC LIMIT 1) x \
               JOIN lmf_orders c ON c.amount > x.total";
    assert_eq!(rows(&db, sql).await, Vec::<Vec<String>>::new(), "{sql}");
}
