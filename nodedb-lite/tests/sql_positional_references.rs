// SPDX-License-Identifier: Apache-2.0

//! Positional ORDER BY, GROUP BY and DISTINCT ON keys, as in PostgreSQL.
//!
//! `ORDER BY 2` names the second SELECT-list column. A `*` counts as the
//! columns it lists: one relation's in storage order, a join's left side
//! then right side. A position outside the list is a bad request, Origin's
//! `42P10`. A schemaless star has no fixed column list, so a position at or
//! after it is refused as unsupported, Origin's `0A000`.
//!
//! A position on a star column names the stored column, never a SELECT
//! alias of the same name. Each alias column shows its own value beside the
//! stored one. A star over a WHERE subquery lists the outer relation's
//! columns alone, under their bare names.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_positional_references

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

/// `pr_items (k, grp, qty)` and `pr_groups (g, label)`. No column's sorted
/// order is the insertion order.
async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION pr_items (k TEXT NOT NULL PRIMARY KEY, grp TEXT, qty BIGINT) \
         WITH storage = 'strict'",
        "CREATE COLLECTION pr_groups (g TEXT NOT NULL PRIMARY KEY, label TEXT) \
         WITH storage = 'strict'",
        "INSERT INTO pr_items (k, grp, qty) VALUES ('i3', 'b', 30), ('i1', 'a', 20), \
         ('i5', 'b', 1), ('i4', 'a', 5), ('i2', 'b', 10)",
        "INSERT INTO pr_groups (g, label) VALUES ('b', 'bee'), ('a', 'ay')",
    ] {
        sql(&db, statement).await;
    }
    db
}

async fn sql(db: &Db, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

async fn refusal(db: &Db, query: &str) -> NodeDbError {
    match db.execute_sql(query, &[]).await {
        Ok(result) => panic!("{query}: expected a refusal, got {result:?}"),
        Err(error) => error,
    }
}

/// A row of text cells and integer cells, written as strings. A cell that
/// parses as an integer is an integer.
fn row(cells: &[&str]) -> Vec<Value> {
    cells
        .iter()
        .map(|cell| match cell.parse::<i64>() {
            Ok(n) => Value::Integer(n),
            Err(_) => Value::String((*cell).into()),
        })
        .collect()
}

fn names(columns: &[&str]) -> Vec<String> {
    columns.iter().map(|c| (*c).to_string()).collect()
}

#[tokio::test]
async fn a_position_outside_the_select_list_is_a_bad_request() {
    let db = open().await;
    for (query, message) in [
        (
            "SELECT k FROM pr_items ORDER BY 2",
            "ORDER BY position 2 is not in select list",
        ),
        (
            "SELECT k FROM pr_items ORDER BY 0",
            "ORDER BY position 0 is not in select list",
        ),
        (
            "SELECT k FROM pr_items ORDER BY -1",
            "ORDER BY position -1 is not in select list",
        ),
        (
            "SELECT * FROM pr_items ORDER BY 4",
            "ORDER BY position 4 is not in select list",
        ),
        (
            "SELECT grp, count(*) FROM pr_items GROUP BY 3",
            "GROUP BY position 3 is not in select list",
        ),
        (
            "SELECT DISTINCT ON (2) k FROM pr_items ORDER BY k",
            "DISTINCT ON position 2 is not in select list",
        ),
    ] {
        let error = refusal(&db, query).await;
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{query}: {error}");
        assert_eq!(error.message(), message, "{query}");
    }
    let error = refusal(&db, "SELECT k FROM pr_items ORDER BY 1.5").await;
    assert!(
        error.message().contains("non-integer constant in ORDER BY"),
        "{error}"
    );
}

#[tokio::test]
async fn a_position_names_its_select_item() {
    let db = open().await;
    assert_eq!(
        sql(&db, "SELECT k, qty FROM pr_items ORDER BY 2 DESC")
            .await
            .rows,
        [
            row(&["i3", "30"]),
            row(&["i1", "20"]),
            row(&["i2", "10"]),
            row(&["i4", "5"]),
            row(&["i5", "1"]),
        ]
    );
    assert_eq!(
        sql(
            &db,
            "SELECT grp, count(*) AS n FROM pr_items GROUP BY 1 ORDER BY 2 DESC, 1"
        )
        .await
        .rows,
        [row(&["b", "3"]), row(&["a", "2"])]
    );
}

/// A star over one strict collection counts its columns in storage order.
#[tokio::test]
async fn a_position_counts_a_single_relation_star() {
    let db = open().await;
    let by_qty = sql(&db, "SELECT * FROM pr_items ORDER BY 3").await;
    assert_eq!(by_qty.columns, names(&["k", "grp", "qty"]));
    assert_eq!(
        by_qty.rows,
        [
            row(&["i5", "b", "1"]),
            row(&["i4", "a", "5"]),
            row(&["i2", "b", "10"]),
            row(&["i1", "a", "20"]),
            row(&["i3", "b", "30"]),
        ]
    );
    // `qty` is 1, and the star's `k`, `grp` and `qty` are 2 to 4.
    assert_eq!(
        sql(&db, "SELECT qty, * FROM pr_items ORDER BY 4 DESC, 2")
            .await
            .rows,
        [
            row(&["30", "i3", "b", "30"]),
            row(&["20", "i1", "a", "20"]),
            row(&["10", "i2", "b", "10"]),
            row(&["5", "i4", "a", "5"]),
            row(&["1", "i5", "b", "1"]),
        ]
    );
    assert_eq!(
        sql(&db, "SELECT * FROM pr_items ORDER BY 2, 3 DESC")
            .await
            .rows,
        [
            row(&["i1", "a", "20"]),
            row(&["i4", "a", "5"]),
            row(&["i3", "b", "30"]),
            row(&["i2", "b", "10"]),
            row(&["i5", "b", "1"]),
        ]
    );
    // DISTINCT ON counts the star the same way.
    assert_eq!(
        sql(
            &db,
            "SELECT DISTINCT ON (2) * FROM pr_items ORDER BY 2, 3 DESC"
        )
        .await
        .rows,
        [row(&["i1", "a", "20"]), row(&["i3", "b", "30"])]
    );
    // A star beside an evaluated entry: 2 is the star's `grp`, 4 the entry.
    assert_eq!(
        sql(&db, "SELECT *, qty + 1 FROM pr_items ORDER BY 2, 3")
            .await
            .rows,
        [
            row(&["i4", "a", "5", "6"]),
            row(&["i1", "a", "20", "21"]),
            row(&["i5", "b", "1", "2"]),
            row(&["i2", "b", "10", "11"]),
            row(&["i3", "b", "30", "31"]),
        ]
    );
    assert_eq!(
        sql(&db, "SELECT *, qty + 1 FROM pr_items ORDER BY 4 DESC")
            .await
            .rows,
        [
            row(&["i3", "b", "30", "31"]),
            row(&["i1", "a", "20", "21"]),
            row(&["i2", "b", "10", "11"]),
            row(&["i4", "a", "5", "6"]),
            row(&["i5", "b", "1", "2"]),
        ]
    );
    let past_the_entry = "SELECT *, qty + 1 FROM pr_items ORDER BY 5";
    let error = refusal(&db, past_the_entry).await;
    assert_eq!(
        error.code(),
        ErrorCode::BAD_REQUEST,
        "{past_the_entry}: {error}"
    );
    assert_eq!(
        error.message(),
        "ORDER BY position 5 is not in select list",
        "{past_the_entry}"
    );
}

/// A star over a join counts the left relation's columns, then the right
/// one's. A qualified star counts its own relation's columns.
#[tokio::test]
async fn a_position_counts_a_join_star() {
    let db = open().await;
    let joined = sql(
        &db,
        "SELECT * FROM pr_items i JOIN pr_groups g ON i.grp = g.g ORDER BY 5 DESC, 3",
    )
    .await;
    assert_eq!(
        joined.columns,
        names(&["i.k", "i.grp", "i.qty", "g.g", "g.label"])
    );
    assert_eq!(
        joined.rows,
        [
            row(&["i5", "b", "1", "b", "bee"]),
            row(&["i2", "b", "10", "b", "bee"]),
            row(&["i3", "b", "30", "b", "bee"]),
            row(&["i4", "a", "5", "a", "ay"]),
            row(&["i1", "a", "20", "a", "ay"]),
        ]
    );
    let qualified = sql(
        &db,
        "SELECT g.*, i.k FROM pr_items i JOIN pr_groups g ON i.grp = g.g ORDER BY 2, 3 DESC",
    )
    .await;
    assert_eq!(qualified.columns, names(&["g.g", "g.label", "i.k"]));
    assert_eq!(
        qualified.rows,
        [
            row(&["a", "ay", "i4"]),
            row(&["a", "ay", "i1"]),
            row(&["b", "bee", "i5"]),
            row(&["b", "bee", "i3"]),
            row(&["b", "bee", "i2"]),
        ]
    );
}

/// A star over a derived table or a CTE counts the body's columns in the
/// body's SELECT-list order, which is the order the result returns.
#[tokio::test]
async fn a_position_counts_a_derived_table_star() {
    let db = open().await;
    let by_qty = [
        row(&["1", "i5"]),
        row(&["5", "i4"]),
        row(&["10", "i2"]),
        row(&["20", "i1"]),
        row(&["30", "i3"]),
    ];
    let by_key = [
        row(&["20", "i1"]),
        row(&["10", "i2"]),
        row(&["30", "i3"]),
        row(&["5", "i4"]),
        row(&["1", "i5"]),
    ];
    for (query, expected) in [
        (
            "SELECT * FROM (SELECT qty, k FROM pr_items) d ORDER BY 1",
            &by_qty,
        ),
        (
            "SELECT * FROM (SELECT qty, k FROM pr_items) d ORDER BY 2",
            &by_key,
        ),
        (
            "WITH d AS (SELECT qty, k FROM pr_items) SELECT * FROM d ORDER BY 2",
            &by_key,
        ),
    ] {
        let result = sql(&db, query).await;
        assert_eq!(result.columns, names(&["qty", "k"]), "{query}");
        assert_eq!(&result.rows, expected, "{query}");
    }
}

/// A columnar star counts its declared columns.
#[tokio::test]
async fn a_position_counts_a_columnar_star() {
    let db = open().await;
    for statement in [
        "CREATE COLLECTION pr_metrics (id TEXT, v BIGINT) WITH storage = 'columnar'",
        "INSERT INTO pr_metrics (id, v) VALUES ('m2', 7), ('m1', 40), ('m3', 12)",
    ] {
        sql(&db, statement).await;
    }
    assert_eq!(
        sql(&db, "SELECT * FROM pr_metrics ORDER BY 2 DESC")
            .await
            .rows,
        [row(&["m1", "40"]), row(&["m3", "12"]), row(&["m2", "7"])]
    );
}

/// A schemaless star has no fixed column list. A position before it still
/// names its item.
#[tokio::test]
async fn a_position_at_or_after_a_schemaless_star_is_refused() {
    let db = open().await;
    for statement in [
        "CREATE COLLECTION pr_docs",
        "INSERT INTO pr_docs (id, v) VALUES ('d2', 5), ('d1', 9), ('d3', 1)",
    ] {
        sql(&db, statement).await;
    }
    for query in [
        "SELECT * FROM pr_docs ORDER BY 1",
        "SELECT id, * FROM pr_docs ORDER BY 2",
        "SELECT DISTINCT ON (1) * FROM pr_docs",
    ] {
        let error = refusal(&db, query).await;
        assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED, "{query}: {error}");
        assert!(error.message().contains("position"), "{query}: {error}");
        assert!(
            error.message().contains("no fixed column list"),
            "{query}: {error}"
        );
    }
    let first: Vec<Value> = sql(&db, "SELECT v, * FROM pr_docs ORDER BY 1")
        .await
        .rows
        .into_iter()
        .filter_map(|cells| cells.into_iter().next())
        .collect();
    assert_eq!(first, row(&["1", "5", "9"]));
}

/// A position on a star column sorts by the stored column, never by a
/// SELECT alias of the same name. Each alias column shows its own value
/// beside the stored one, renamed or evaluated, on every shape.
#[tokio::test]
async fn a_star_position_never_reads_an_alias_of_the_same_name() {
    let db = open().await;
    let single = |alias: [&str; 5]| {
        vec![
            row(&["i1", "a", "20", alias[0]]),
            row(&["i2", "b", "10", alias[1]]),
            row(&["i3", "b", "30", alias[2]]),
            row(&["i4", "a", "5", alias[3]]),
            row(&["i5", "b", "1", alias[4]]),
        ]
    };
    for (query, expected) in [
        (
            "SELECT *, qty AS k FROM pr_items ORDER BY 1",
            single(["20", "10", "30", "5", "1"]),
        ),
        (
            "SELECT *, qty * 10 AS k FROM pr_items ORDER BY 1",
            single(["200", "100", "300", "50", "10"]),
        ),
    ] {
        let result = sql(&db, query).await;
        assert_eq!(result.columns, names(&["k", "grp", "qty", "k"]), "{query}");
        assert_eq!(result.rows, expected, "{query}");
    }

    let joined = |alias: [&str; 5]| {
        vec![
            row(&["i1", "a", "20", "a", "ay", alias[0]]),
            row(&["i2", "b", "10", "b", "bee", alias[1]]),
            row(&["i3", "b", "30", "b", "bee", alias[2]]),
            row(&["i4", "a", "5", "a", "ay", alias[3]]),
            row(&["i5", "b", "1", "b", "bee", alias[4]]),
        ]
    };
    for (query, expected) in [
        (
            "SELECT *, g.label AS k FROM pr_items i JOIN pr_groups g ON i.grp = g.g ORDER BY 1",
            joined(["ay", "bee", "bee", "ay", "bee"]),
        ),
        (
            "SELECT *, i.qty + 1 AS k FROM pr_items i JOIN pr_groups g ON i.grp = g.g \
             ORDER BY 1",
            joined(["21", "11", "31", "6", "2"]),
        ),
    ] {
        let result = sql(&db, query).await;
        assert_eq!(
            result.columns,
            names(&["i.k", "i.grp", "i.qty", "g.g", "g.label", "k"]),
            "{query}"
        );
        assert_eq!(result.rows, expected, "{query}");
    }

    // A LATERAL star lists the inner SELECT list alone, never the key the
    // inner read matches the outer row by.
    let lateral = "SELECT *, i.qty + 1 AS k FROM pr_items i, LATERAL (SELECT g.label \
                   FROM pr_groups g WHERE g.g = i.grp ORDER BY g.label LIMIT 1) x ORDER BY 1";
    let result = sql(&db, lateral).await;
    assert_eq!(
        result.columns,
        names(&["i.k", "i.grp", "i.qty", "x.label", "k"]),
        "{lateral}"
    );
    assert_eq!(
        result.rows,
        [
            row(&["i1", "a", "20", "ay", "21"]),
            row(&["i2", "b", "10", "bee", "11"]),
            row(&["i3", "b", "30", "bee", "31"]),
            row(&["i4", "a", "5", "ay", "6"]),
            row(&["i5", "b", "1", "bee", "2"]),
        ],
        "{lateral}"
    );

    // DISTINCT ON (2) groups by the stored `grp`, not by the alias.
    let distinct = "SELECT DISTINCT ON (2) *, qty + 1 AS grp FROM pr_items ORDER BY 2, 3 DESC";
    let result = sql(&db, distinct).await;
    assert_eq!(
        result.columns,
        names(&["k", "grp", "qty", "grp"]),
        "{distinct}"
    );
    assert_eq!(
        result.rows,
        [row(&["i1", "a", "20", "21"]), row(&["i3", "b", "30", "31"])],
        "{distinct}"
    );

    // A CTE body writes its alias beside its own star.
    let cte = "WITH c AS (SELECT *, qty * 10 AS k FROM pr_items) SELECT * FROM c ORDER BY 3";
    let result = sql(&db, cte).await;
    assert_eq!(result.columns, names(&["k", "grp", "qty", "k"]), "{cte}");
    assert_eq!(
        result.rows,
        [
            row(&["i5", "b", "1", "10"]),
            row(&["i4", "a", "5", "50"]),
            row(&["i2", "b", "10", "100"]),
            row(&["i1", "a", "20", "200"]),
            row(&["i3", "b", "30", "300"]),
        ],
        "{cte}"
    );
}

/// A schemaless star lists each row's fields, and an alias of the same name
/// shows its own value beside the stored one.
#[tokio::test]
async fn a_schemaless_alias_beside_a_star_shows_its_own_value() {
    let db = open().await;
    for statement in [
        "CREATE COLLECTION pr_notes",
        "INSERT INTO pr_notes (id, v) VALUES ('d2', 5), ('d1', 9), ('d3', 1)",
    ] {
        sql(&db, statement).await;
    }
    let query = "SELECT v, *, v * 2 AS id FROM pr_notes ORDER BY 1";
    let result = sql(&db, query).await;
    assert_eq!(result.columns, names(&["v", "id", "v", "id"]), "{query}");
    assert_eq!(
        result.rows,
        [
            row(&["1", "d3", "1", "2"]),
            row(&["5", "d2", "5", "10"]),
            row(&["9", "d1", "9", "18"]),
        ],
        "{query}"
    );
}

/// A grouped star lists its columns, each a GROUP BY key. A position counts
/// them, and an alias of a key's name shows its own value.
#[tokio::test]
async fn a_grouped_star_lists_its_columns() {
    let db = open().await;
    let query = "SELECT *, qty + 1 AS k FROM pr_items GROUP BY 1, 2, 3 ORDER BY 1";
    let result = sql(&db, query).await;
    assert_eq!(result.columns, names(&["k", "grp", "qty", "k"]), "{query}");
    assert_eq!(
        result.rows,
        [
            row(&["i1", "a", "20", "21"]),
            row(&["i2", "b", "10", "11"]),
            row(&["i3", "b", "30", "31"]),
            row(&["i4", "a", "5", "6"]),
            row(&["i5", "b", "1", "2"]),
        ],
        "{query}"
    );
}

/// A WHERE subquery joins around the scan and emits only the outer rows. A
/// star beside an evaluated entry lists the outer collection's columns
/// alone, under their bare names, and the alias shows its own value.
#[tokio::test]
async fn a_star_over_a_where_subquery_lists_only_the_outer_columns() {
    let db = open().await;
    let bee = vec![
        row(&["i2", "b", "10", "11"]),
        row(&["i3", "b", "30", "31"]),
        row(&["i5", "b", "1", "2"]),
    ];
    let ay = vec![row(&["i1", "a", "20", "21"]), row(&["i4", "a", "5", "6"])];
    for (query, expected) in [
        (
            "SELECT *, qty + 1 AS k FROM pr_items \
             WHERE grp IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY 1",
            &bee,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_items \
             WHERE grp NOT IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY 1",
            &ay,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_items WHERE EXISTS \
             (SELECT 1 FROM pr_groups g WHERE g.g = pr_items.grp AND g.label = 'ay') \
             ORDER BY 1",
            &ay,
        ),
    ] {
        let result = sql(&db, query).await;
        assert_eq!(result.columns, names(&["k", "grp", "qty", "k"]), "{query}");
        assert_eq!(&result.rows, expected, "{query}");
    }
    // Without an evaluated entry the join itself shapes the list.
    let star = sql(
        &db,
        "SELECT * FROM pr_items WHERE grp IN (SELECT g FROM pr_groups WHERE label = 'ay') \
         ORDER BY qty",
    )
    .await;
    assert_eq!(star.columns, names(&["k", "grp", "qty"]));
    assert_eq!(star.rows, [row(&["i4", "a", "5"]), row(&["i1", "a", "20"])]);
    let named = sql(
        &db,
        "SELECT k, qty * 2 AS twice FROM pr_items \
         WHERE grp IN (SELECT g FROM pr_groups WHERE label = 'ay') ORDER BY k",
    )
    .await;
    assert_eq!(named.columns, names(&["k", "twice"]));
    assert_eq!(named.rows, [row(&["i1", "40"]), row(&["i4", "10"])]);
}

/// The same over a schemaless collection, whose star lists each row's
/// fields. A position cannot count that star, so the rows sort by name.
#[tokio::test]
async fn a_schemaless_star_over_a_where_subquery_lists_only_the_outer_fields() {
    let db = open().await;
    for statement in [
        "CREATE COLLECTION pr_free",
        "INSERT INTO pr_free (id, k, grp, qty) VALUES ('d3', 'i3', 'b', 30), \
         ('d1', 'i1', 'a', 20), ('d5', 'i5', 'b', 1), ('d4', 'i4', 'a', 5), \
         ('d2', 'i2', 'b', 10)",
    ] {
        sql(&db, statement).await;
    }
    let bee = vec![("i5", 1, 2), ("i2", 10, 11), ("i3", 30, 31)];
    let ay = vec![("i4", 5, 6), ("i1", 20, 21)];
    for (query, expected) in [
        (
            "SELECT *, qty + 1 AS k FROM pr_free \
             WHERE grp IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY qty",
            &bee,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_free \
             WHERE grp NOT IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY qty",
            &ay,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_free WHERE EXISTS \
             (SELECT 1 FROM pr_groups g WHERE g.g = pr_free.grp AND g.label = 'ay') \
             ORDER BY qty",
            &ay,
        ),
    ] {
        let result = sql(&db, query).await;
        let (alias, stored) = result
            .columns
            .split_last()
            .unwrap_or_else(|| panic!("{query}: no columns"));
        assert_eq!(alias, "k", "{query}: {:?}", result.columns);
        let mut listed = stored.to_vec();
        listed.sort();
        assert_eq!(listed, names(&["grp", "id", "k", "qty"]), "{query}");
        let at = |name: &str| {
            stored
                .iter()
                .position(|column| column == name)
                .unwrap_or_else(|| panic!("{query}: {name} missing from {:?}", result.columns))
        };
        let (key, qty, last) = (at("k"), at("qty"), stored.len());
        let got: Vec<(String, i64, i64)> = result
            .rows
            .iter()
            .map(|cells| match (&cells[key], &cells[qty], &cells[last]) {
                (Value::String(k), Value::Integer(q), Value::Integer(alias)) => {
                    (k.clone(), *q, *alias)
                }
                other => panic!("{query}: {other:?}"),
            })
            .collect();
        let want: Vec<(String, i64, i64)> = expected
            .iter()
            .map(|(k, q, alias)| ((*k).to_string(), *q, *alias))
            .collect();
        assert_eq!(got, want, "{query}");
    }
}
