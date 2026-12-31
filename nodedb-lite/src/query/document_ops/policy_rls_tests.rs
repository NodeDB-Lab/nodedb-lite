// SPDX-License-Identifier: Apache-2.0

//! Regression tests for cross-tenant and op-scoped RLS write checks across
//! all four SQL engines (`document_schemaless`, `document_strict`, `kv`, and
//! `columnar`).

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_physical::physical_plan::KvBatchIntent;
use nodedb_types::Value;

use crate::auth::{AuthContext, RlsOp, RlsPolicy};
use crate::query::kv_ops::body::encode_kv_map;
use crate::query::kv_ops::writes::kv_batch_write;
use crate::{NodeDbLite, PagedbStorageMem};

fn org_ctx(sub: &str, org_id: &str) -> AuthContext {
    AuthContext {
        sub: Some(sub.into()),
        org_id: Some(org_id.into()),
        roles: vec!["member".into()],
        permissions: Vec::new(),
        act: None,
        impersonated_by: None,
        custom: HashMap::new(),
    }
}

async fn open_mem() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec(db: &NodeDbLite<PagedbStorageMem>, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn exec_err(db: &NodeDbLite<PagedbStorageMem>, sql: &str) {
    let res = db.execute_sql(sql, &[]).await;
    assert!(res.is_err(), "expected RLS denial for `{sql}`, got {res:?}");
}

async fn assert_org_b_untouched(db: &NodeDbLite<PagedbStorageMem>, query: &str) {
    db.set_auth_context(org_ctx("bob", "org-b"));
    let res = db.execute_sql(query, &[]).await.expect("read org-b");
    assert_eq!(res.rows.len(), 1, "org-b row must survive for `{query}`");
    assert_eq!(res.rows[0][0], Value::String("org-b".into()));
    assert_eq!(res.rows[0][1], Value::String("secret".into()));
}

#[tokio::test]
async fn cross_tenant_overwrite_is_refused_on_all_four_engines() {
    let db = open_mem().await;
    exec(
        &db,
        "CREATE COLLECTION docs (id TEXT PRIMARY KEY, org_id TEXT, body TEXT)",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION strict_docs (id TEXT NOT NULL PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH storage = 'strict'",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION kv_docs (key TEXT PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH (engine = 'kv')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION col_docs (id TEXT NOT NULL PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH storage = 'columnar'",
    )
    .await;

    exec(
        &db,
        "INSERT INTO docs (id, org_id, body) VALUES ('r1', 'org-b', 'secret')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO strict_docs (id, org_id, body) VALUES ('r1', 'org-b', 'secret')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO kv_docs (key, org_id, body) VALUES ('r1', 'org-b', 'secret')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO col_docs (id, org_id, body) VALUES ('r1', 'org-b', 'secret')",
    )
    .await;

    for col in ["docs", "strict_docs", "kv_docs", "col_docs"] {
        db.add_rls_policy(RlsPolicy::new(
            format!("{col}_tenant"),
            col,
            "org_id = $auth.org_id",
        ));
    }

    db.set_auth_context(org_ctx("alice", "org-a"));

    // Document (schemaless)
    exec_err(
        &db,
        "UPDATE docs SET org_id = 'org-a', body = 'pwn' WHERE id = 'r1'",
    )
    .await;
    exec_err(
        &db,
        "UPSERT INTO docs (id, org_id, body) VALUES ('r1', 'org-a', 'pwn')",
    )
    .await;
    exec_err(
        &db,
        "INSERT INTO docs (id, org_id, body) VALUES ('r1', 'org-a', 'pwn') \
         ON CONFLICT (id) DO UPDATE SET org_id = 'org-a', body = 'pwn'",
    )
    .await;
    exec_err(&db, "DELETE FROM docs WHERE id = 'r1'").await;

    // Document (strict)
    exec_err(
        &db,
        "UPDATE strict_docs SET org_id = 'org-a', body = 'pwn' WHERE id = 'r1'",
    )
    .await;
    exec_err(
        &db,
        "UPSERT INTO strict_docs (id, org_id, body) VALUES ('r1', 'org-a', 'pwn')",
    )
    .await;
    exec_err(
        &db,
        "INSERT INTO strict_docs (id, org_id, body) VALUES ('r1', 'org-a', 'pwn') \
         ON CONFLICT (id) DO UPDATE SET org_id = 'org-a', body = 'pwn'",
    )
    .await;
    exec_err(&db, "DELETE FROM strict_docs WHERE id = 'r1'").await;

    // Key-Value (SQL + batch intents)
    exec_err(
        &db,
        "UPDATE kv_docs SET org_id = 'org-a', body = 'pwn' WHERE key = 'r1'",
    )
    .await;
    exec_err(
        &db,
        "UPSERT INTO kv_docs (key, org_id, body) VALUES ('r1', 'org-a', 'pwn')",
    )
    .await;
    exec_err(
        &db,
        "INSERT INTO kv_docs (key, org_id, body) VALUES ('r1', 'org-a', 'pwn') \
         ON CONFLICT (key) DO UPDATE SET org_id = 'org-a', body = 'pwn'",
    )
    .await;
    exec_err(&db, "DELETE FROM kv_docs WHERE key = 'r1'").await;
    let pwn_kv = encode_kv_map(HashMap::from([
        ("org_id".into(), Value::String("org-a".into())),
        ("body".into(), Value::String("pwn".into())),
    ]))
    .expect("encode kv");
    for intent in [
        KvBatchIntent::Put,
        KvBatchIntent::Upsert,
        KvBatchIntent::UpsertPreserve {
            zero_ttls: Vec::new(),
        },
        KvBatchIntent::CarryAbsoluteExpiry,
        KvBatchIntent::UpdateIfPresent,
        KvBatchIntent::Merge {
            updates: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            zero_ttls: Vec::new(),
        },
    ] {
        let res = kv_batch_write(
            &db.query_engine,
            "kv_docs",
            &[(b"r1".to_vec(), pwn_kv.clone())],
            0,
            &intent,
        )
        .await;
        assert!(res.is_err(), "expected KV batch RLS denial for {intent:?}");
    }

    // Columnar
    exec_err(
        &db,
        "UPDATE col_docs SET org_id = 'org-a', body = 'pwn' WHERE id = 'r1'",
    )
    .await;
    exec_err(
        &db,
        "UPSERT INTO col_docs (id, org_id, body) VALUES ('r1', 'org-a', 'pwn')",
    )
    .await;
    exec_err(
        &db,
        "INSERT INTO col_docs (id, org_id, body) VALUES ('r1', 'org-a', 'pwn') \
         ON CONFLICT (id) DO UPDATE SET org_id = 'org-a', body = 'pwn'",
    )
    .await;
    exec_err(&db, "DELETE FROM col_docs WHERE id = 'r1'").await;

    // Verify org-b rows remain untouched across all 4 engines.
    assert_org_b_untouched(&db, "SELECT org_id, body FROM docs WHERE id = 'r1'").await;
    assert_org_b_untouched(&db, "SELECT org_id, body FROM strict_docs WHERE id = 'r1'").await;
    assert_org_b_untouched(&db, "SELECT org_id, body FROM kv_docs WHERE key = 'r1'").await;
    assert_org_b_untouched(&db, "SELECT org_id, body FROM col_docs WHERE id = 'r1'").await;
}

#[tokio::test]
async fn insert_only_caller_cannot_update_upsert_or_delete_existing_rows() {
    let db = open_mem().await;
    exec(
        &db,
        "CREATE COLLECTION docs (id TEXT PRIMARY KEY, org_id TEXT, body TEXT)",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION strict_docs (id TEXT NOT NULL PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH storage = 'strict'",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION kv_docs (key TEXT PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH (engine = 'kv')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION col_docs (id TEXT NOT NULL PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH storage = 'columnar'",
    )
    .await;

    for col in ["docs", "strict_docs", "kv_docs", "col_docs"] {
        db.add_rls_policy(RlsPolicy::for_ops(
            format!("{col}_insert_only"),
            col,
            vec![RlsOp::Insert],
            None,
            Some("org_id = $auth.org_id".into()),
        ));
        db.add_rls_policy(RlsPolicy::for_ops(
            format!("{col}_deny_update_delete"),
            col,
            vec![RlsOp::Update, RlsOp::Delete],
            None,
            Some("1 = 0".into()),
        ));
    }

    db.set_auth_context(org_ctx("alice", "org-a"));

    // Brand-new INSERT succeeds on all 4 engines.
    exec(
        &db,
        "INSERT INTO docs (id, org_id, body) VALUES ('r1', 'org-a', 'orig')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO strict_docs (id, org_id, body) VALUES ('r1', 'org-a', 'orig')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO kv_docs (key, org_id, body) VALUES ('r1', 'org-a', 'orig')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO col_docs (id, org_id, body) VALUES ('r1', 'org-a', 'orig')",
    )
    .await;

    // Existing row UPDATE / UPSERT / ON CONFLICT DO UPDATE / DELETE are all refused.
    for (col, key) in [
        ("docs", "id"),
        ("strict_docs", "id"),
        ("kv_docs", "key"),
        ("col_docs", "id"),
    ] {
        exec_err(
            &db,
            &format!("UPDATE {col} SET body = 'changed' WHERE {key} = 'r1'"),
        )
        .await;
        exec_err(
            &db,
            &format!("UPSERT INTO {col} ({key}, org_id, body) VALUES ('r1', 'org-a', 'changed')"),
        )
        .await;
        exec_err(
            &db,
            &format!(
                "INSERT INTO {col} ({key}, org_id, body) VALUES ('r1', 'org-a', 'changed') \
                 ON CONFLICT ({key}) DO UPDATE SET body = 'changed'"
            ),
        )
        .await;
        exec_err(&db, &format!("DELETE FROM {col} WHERE {key} = 'r1'")).await;
    }

    // Re-read after refusals: every row must still hold body = 'orig'.
    for (col, key) in [
        ("docs", "id"),
        ("strict_docs", "id"),
        ("kv_docs", "key"),
        ("col_docs", "id"),
    ] {
        let res = db
            .execute_sql(&format!("SELECT body FROM {col} WHERE {key} = 'r1'"), &[])
            .await
            .expect("read orig");
        assert_eq!(res.rows.len(), 1, "{col} row must survive");
        assert_eq!(res.rows[0][0], Value::String("orig".into()));
    }
}

#[tokio::test]
async fn intra_batch_duplicate_key_requires_update_permission() {
    let db = open_mem().await;
    exec(
        &db,
        "CREATE COLLECTION kv_dup (key TEXT PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH (engine = 'kv')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION col_dup (id TEXT NOT NULL PRIMARY KEY, org_id TEXT, body TEXT) \
         WITH storage = 'columnar'",
    )
    .await;
    for col in ["kv_dup", "col_dup"] {
        db.add_rls_policy(RlsPolicy::for_ops(
            format!("{col}_insert_only"),
            col,
            vec![RlsOp::Insert],
            None,
            Some("org_id = $auth.org_id".into()),
        ));
        db.add_rls_policy(RlsPolicy::for_ops(
            format!("{col}_deny_update"),
            col,
            vec![RlsOp::Update],
            None,
            Some("1 = 0".into()),
        ));
    }
    db.set_auth_context(org_ctx("alice", "org-a"));

    // KV batch intents inserting then overwriting the same key must fail atomically.
    let v1 = encode_kv_map(HashMap::from([
        ("org_id".into(), Value::String("org-a".into())),
        ("body".into(), Value::String("first".into())),
    ]))
    .expect("encode v1");
    let v2 = encode_kv_map(HashMap::from([
        ("org_id".into(), Value::String("org-a".into())),
        ("body".into(), Value::String("second".into())),
    ]))
    .expect("encode v2");
    let entries = vec![(b"k1".to_vec(), v1), (b"k1".to_vec(), v2)];
    for intent in [
        KvBatchIntent::Put,
        KvBatchIntent::Upsert,
        KvBatchIntent::UpsertPreserve {
            zero_ttls: Vec::new(),
        },
        KvBatchIntent::CarryAbsoluteExpiry,
        KvBatchIntent::Merge {
            updates: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            zero_ttls: Vec::new(),
        },
    ] {
        let res = kv_batch_write(&db.query_engine, "kv_dup", &entries, 0, &intent).await;
        assert!(
            res.is_err(),
            "expected intra-batch UPDATE denial for {intent:?}"
        );
    }
    let kv_rows = db
        .execute_sql("SELECT body FROM kv_dup WHERE key = 'k1'", &[])
        .await
        .expect("read kv_dup");
    assert!(
        kv_rows.rows.is_empty(),
        "rejected KV batch must write nothing"
    );

    // Columnar multi-row INSERT inserting then overwriting the same key must fail atomically.
    exec_err(
        &db,
        "INSERT INTO col_dup (id, org_id, body) VALUES \
         ('k1', 'org-a', 'first'), ('k1', 'org-a', 'second')",
    )
    .await;
    let col_rows = db
        .execute_sql("SELECT body FROM col_dup WHERE id = 'k1'", &[])
        .await
        .expect("read col_dup");
    assert!(
        col_rows.rows.is_empty(),
        "rejected columnar batch must write nothing"
    );
}
