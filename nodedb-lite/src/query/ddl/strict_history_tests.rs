// SPDX-License-Identifier: Apache-2.0
//! SQL-created strict collections retain history across durable reopen.

use nodedb_client::NodeDb;
use nodedb_types::{NANOS_PER_MS, Value};

use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

async fn open(path: &std::path::Path) -> std::sync::Arc<NodeDbLite<PagedbStorageDefault>> {
    NodeDbLite::open_at_path_with_config(
        path,
        Encryption::Plaintext,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open storage")
}

async fn system_ordinal(db: &NodeDbLite<PagedbStorageDefault>, collection: &str) -> i64 {
    let rows = db
        .strict_engine()
        .list_rows(collection)
        .await
        .expect("stored rows");
    assert_eq!(rows.len(), 1);
    let Value::Integer(ordinal) = rows[0][0] else {
        panic!("expected system ordinal")
    };
    assert!(ordinal > 1_000_000_000_000_000);
    ordinal
}

fn reserve_next_millisecond() {
    crate::runtime::reserve_system_ordinals(
        crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
        (2 * NANOS_PER_MS) as usize,
    );
}

#[tokio::test]
async fn strict_sql_mutations_retain_versions_after_flush_and_reopen() {
    for create in [
        "CREATE COLLECTION records (id BIGINT PRIMARY KEY, value TEXT) WITH (storage='strict', bitemporal=true)",
        "CREATE TABLE records (id BIGINT PRIMARY KEY, value TEXT) WITH (bitemporal=true)",
        "CREATE TABLE records (value TEXT) BITEMPORAL",
    ] {
        let directory = tempfile::tempdir().expect("database directory");
        let path = directory.path().join("history.db");
        let db = open(&path).await;
        db.execute_sql(create, &[])
            .await
            .expect("temporal creation");
        let schema = db.strict_engine().schema("records").expect("schema");
        let key = if schema.columns[3].name == "_rowid" {
            "_rowid"
        } else {
            "id"
        };
        db.execute_sql(
            &format!("INSERT INTO records ({key}, value) VALUES (1, 'first')"),
            &[],
        )
        .await
        .expect("SQL insert");
        let inserted = system_ordinal(&db, "records").await;
        reserve_next_millisecond();
        db.execute_sql(
            &format!("UPDATE records SET value = 'second' WHERE {key} = 1"),
            &[],
        )
        .await
        .expect("SQL update");
        let updated = system_ordinal(&db, "records").await;
        assert!(updated / NANOS_PER_MS > inserted / NANOS_PER_MS);
        reserve_next_millisecond();
        db.execute_sql(&format!("DELETE FROM records WHERE {key} = 1"), &[])
            .await
            .expect("SQL delete");
        let deleted = crate::runtime::next_system_ordinal(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
        );
        assert!(deleted / NANOS_PER_MS > updated / NANOS_PER_MS);
        db.flush().await.expect("flush");
        db.shutdown().await;
        drop(db);

        let reopened = open(&path).await;
        assert_eq!(
            reopened
                .strict_engine()
                .schema("records")
                .expect("restored schema"),
            schema
        );
        for (ordinal, expected) in [
            (inserted, Some("first")),
            (updated, Some("second")),
            (deleted, None),
        ] {
            let cut = ordinal / NANOS_PER_MS;
            let result = reopened
                .execute_sql(
                    &format!("SELECT value FROM records AS OF SYSTEM TIME {cut} WHERE {key} = 1"),
                    &[],
                )
                .await
                .expect("retained SQL cut");
            let expected = expected
                .into_iter()
                .map(|value| vec![Value::String(value.into())])
                .collect::<Vec<_>>();
            assert_eq!(result.rows, expected, "{create} at {cut}");
        }
        let all = reopened
            .execute_sql(
                "SELECT value FROM records AS OF SYSTEM TIME NULL ORDER BY value",
                &[],
            )
            .await
            .expect("SQL all versions");
        assert_eq!(
            all.rows,
            vec![
                vec![Value::String("first".into())],
                vec![Value::String("second".into())]
            ]
        );
        assert!(
            reopened
                .execute_sql("SELECT value FROM records", &[])
                .await
                .expect("current rows")
                .rows
                .is_empty()
        );
        reopened.shutdown().await;
    }
}
