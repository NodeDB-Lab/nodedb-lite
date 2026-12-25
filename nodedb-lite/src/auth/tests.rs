// SPDX-License-Identifier: Apache-2.0

//! Unit and integration tests for offline-first local `$auth.*` RLS enforcement.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::KvBatchIntent;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::document::Document;
use nodedb_types::{RlsWriteCheck, Value};

use crate::auth::{AuthContext, RlsOp, RlsPolicy, compile_predicate};
use crate::error::LiteError;
use crate::query::kv_ops::writes::kv_batch_write;
use crate::{NodeDbLite, PagedbStorageMem};

fn tenant_ctx(sub: &str, org_id: &str) -> AuthContext {
    AuthContext {
        sub: Some(sub.into()),
        org_id: Some(org_id.into()),
        roles: vec!["member".into()],
        permissions: vec!["notes:read".into(), "notes:write".into()],
        act: None,
        impersonated_by: None,
        custom: HashMap::new(),
    }
}

async fn open_mem() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

#[test]
fn predicate_handles_act_impersonated_by_and_custom_jwt_claim() {
    let crs = CrsContext::builtin_only();
    let mut custom = HashMap::new();
    custom.insert("region".into(), Value::String("eu-west".into()));
    let ctx = AuthContext {
        sub: Some("user-1".into()),
        org_id: Some("org-a".into()),
        roles: vec!["editor".into()],
        permissions: vec!["docs:write".into()],
        act: Some("agent-bot".into()),
        impersonated_by: Some("admin-9".into()),
        custom,
    };

    let filters = compile_predicate(
        "org_id = $auth.org_id AND region = jwt_claim('custom.region') \
         AND $auth.act = 'agent-bot' AND $auth.impersonated_by = 'admin-9'",
        Some(&ctx),
    )
    .expect("compile");

    let matching = Value::Object(HashMap::from([
        ("org_id".into(), Value::String("org-a".into())),
        ("region".into(), Value::String("eu-west".into())),
    ]));
    let wrong_region = Value::Object(HashMap::from([
        ("org_id".into(), Value::String("org-a".into())),
        ("region".into(), Value::String("us-east".into())),
    ]));
    assert!(ScanFilter::rls_admits_value(&filters, &matching, &crs));
    assert!(!ScanFilter::rls_admits_value(&filters, &wrong_region, &crs));

    let wrong_actor = compile_predicate("$auth.act = 'other-bot'", Some(&ctx)).expect("compile");
    assert!(!ScanFilter::rls_admits_value(&wrong_actor, &matching, &crs));

    let missing_claim = compile_predicate("region = jwt_claim('custom.missing')", Some(&ctx));
    assert!(matches!(
        missing_claim,
        Err(LiteError::AuthorizationDenied { .. })
    ));

    let missing_auth = compile_predicate("org_id = $auth.org_id", None);
    assert!(matches!(
        missing_auth,
        Err(LiteError::AuthorizationDenied { .. })
    ));
}

#[test]
fn auth_id_aliases_auth_sub() {
    let crs = CrsContext::builtin_only();
    let ctx = tenant_ctx("user-alias", "org-a");

    assert_eq!(ctx.resolve_auth_ref("id"), ctx.resolve_auth_ref("sub"));
    assert_eq!(
        ctx.jwt_claim("id"),
        Some(Value::String("user-alias".into()))
    );

    let filters = compile_predicate("owner_id = $auth.id", Some(&ctx)).expect("compile $auth.id");
    let mine = Value::Object(HashMap::from([(
        "owner_id".into(),
        Value::String("user-alias".into()),
    )]));
    let other = Value::Object(HashMap::from([(
        "owner_id".into(),
        Value::String("user-other".into()),
    )]));
    assert!(ScanFilter::rls_admits_value(&filters, &mine, &crs));
    assert!(!ScanFilter::rls_admits_value(&filters, &other, &crs));
}

#[test]
fn auth_context_json_round_trip_via_sonic_rs() {
    let json = r#"{
        "sub": "u1",
        "org_id": "org-a",
        "roles": ["admin"],
        "permissions": ["read"],
        "act": "svc",
        "impersonated_by": "ops-1",
        "custom": {"region": "ap-southeast"}
    }"#;
    let ctx: AuthContext = sonic_rs::from_str(json).expect("deserialize");
    assert_eq!(ctx.sub.as_deref(), Some("u1"));
    assert_eq!(ctx.org_id.as_deref(), Some("org-a"));
    assert_eq!(ctx.act.as_deref(), Some("svc"));
    assert_eq!(ctx.impersonated_by.as_deref(), Some("ops-1"));
    assert_eq!(
        ctx.jwt_claim("custom.region"),
        Some(Value::String("ap-southeast".into()))
    );
}

#[tokio::test]
async fn tenant_isolation_blocks_cross_tenant_reads_and_writes_offline() {
    let db = open_mem().await;
    db.execute_sql(
        "CREATE COLLECTION notes (id TEXT PRIMARY KEY, org_id TEXT, body TEXT)",
        &[],
    )
    .await
    .expect("create");

    // Seed rows while no policy is attached.
    db.execute_sql(
        "INSERT INTO notes (id, org_id, body) VALUES ('n1', 'org-a', 'alpha')",
        &[],
    )
    .await
    .expect("insert a");
    db.execute_sql(
        "INSERT INTO notes (id, org_id, body) VALUES ('n2', 'org-b', 'beta')",
        &[],
    )
    .await
    .expect("insert b");

    db.add_rls_policy(RlsPolicy::new(
        "notes_tenant",
        "notes",
        "org_id = $auth.org_id",
    ));
    assert_eq!(db.rls_policies().len(), 1);

    // Missing AuthContext must fail closed for both reads and writes.
    assert!(
        db.execute_sql("SELECT id, org_id, body FROM notes", &[])
            .await
            .is_err()
    );
    assert!(
        db.execute_sql(
            "INSERT INTO notes (id, org_id, body) VALUES ('n3', 'org-a', 'unauth')",
            &[],
        )
        .await
        .is_err()
    );
    assert!(db.document_get("notes", "n1").await.is_err());

    // Tenant A sees only org-a rows.
    db.set_auth_context(tenant_ctx("user-a", "org-a"));
    let res = db
        .execute_sql("SELECT id, org_id, body FROM notes", &[])
        .await
        .expect("select tenant a");
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], Value::String("n1".into()));

    // Tenant A cannot read Tenant B row by key via SQL or document API.
    let by_id = db
        .execute_sql("SELECT id FROM notes WHERE id = 'n2'", &[])
        .await
        .expect("point get");
    assert!(by_id.rows.is_empty());
    assert!(
        db.document_get("notes", "n2")
            .await
            .expect("doc get")
            .is_none()
    );

    // Tenant A cannot insert, update, or delete Tenant B rows.
    assert!(
        db.execute_sql(
            "INSERT INTO notes (id, org_id, body) VALUES ('n3', 'org-b', 'spoof')",
            &[],
        )
        .await
        .is_err()
    );
    assert!(
        db.execute_sql("UPDATE notes SET body = 'tamper' WHERE id = 'n2'", &[])
            .await
            .is_err()
    );
    assert!(
        db.execute_sql("DELETE FROM notes WHERE id = 'n2'", &[])
            .await
            .is_err()
    );

    let mut spoof_doc = Document::new("n4");
    spoof_doc.set("org_id", Value::String("org-b".into()));
    spoof_doc.set("body", Value::String("api-spoof".into()));
    assert!(db.document_put("notes", spoof_doc).await.is_err());

    // Tenant A can insert its own row.
    db.execute_sql(
        "INSERT INTO notes (id, org_id, body) VALUES ('n5', 'org-a', 'own')",
        &[],
    )
    .await
    .expect("insert own");

    // Clearing auth context fails closed again; removing policy restores access.
    db.clear_auth_context();
    assert!(db.auth_context().is_none());
    assert!(db.execute_sql("SELECT id FROM notes", &[]).await.is_err());
    assert!(db.remove_rls_policy("notes_tenant"));
    assert!(db.rls_policies().is_empty());
    let all = db
        .execute_sql("SELECT id FROM notes", &[])
        .await
        .expect("select all");
    assert_eq!(all.rows.len(), 3);
}

#[tokio::test]
async fn kv_batch_write_enforces_rls_write_check_fail_closed() {
    let db = open_mem().await;
    db.execute_sql(
        "CREATE COLLECTION kv_docs (key TEXT PRIMARY KEY, org_id TEXT, value TEXT) \
         WITH (engine='kv')",
        &[],
    )
    .await
    .expect("create kv");

    let engine = &db.query_engine;
    let body_b = crate::query::kv_ops::body::encode_kv_map(HashMap::from([
        ("org_id".to_string(), Value::String("org-b".into())),
        ("value".to_string(), Value::String("secret".into())),
    ]))
    .expect("encode");
    let entries = vec![(b"k-b".to_vec(), body_b)];

    // PendingInjection must fail closed before writing anything.
    let pending = kv_batch_write(
        engine,
        "kv_docs",
        &entries,
        0,
        &KvBatchIntent::Merge {
            updates: Vec::new(),
            rls_write_check: RlsWriteCheck::PendingInjection,
            zero_ttls: Vec::new(),
        },
    )
    .await;
    assert!(matches!(
        pending,
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Predicate matching only org-a must reject org-b row atomically.
    let org_a_filter = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "org_id".into(),
        op: FilterOp::Eq,
        value: Value::String("org-a".into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode predicate");
    let denied = kv_batch_write(
        engine,
        "kv_docs",
        &entries,
        0,
        &KvBatchIntent::Merge {
            updates: Vec::new(),
            rls_write_check: RlsWriteCheck::Predicate(org_a_filter.clone()),
            zero_ttls: Vec::new(),
        },
    )
    .await;
    assert!(matches!(denied, Err(LiteError::AuthorizationDenied { .. })));

    let after_denied = db
        .execute_sql("SELECT key FROM kv_docs", &[])
        .await
        .expect("select kv");
    assert!(after_denied.rows.is_empty());

    // Matching org-a row is admitted.
    let body_a = crate::query::kv_ops::body::encode_kv_map(HashMap::from([
        ("org_id".to_string(), Value::String("org-a".into())),
        ("value".to_string(), Value::String("ok".into())),
    ]))
    .expect("encode");
    kv_batch_write(
        engine,
        "kv_docs",
        &[(b"k-a".to_vec(), body_a)],
        0,
        &KvBatchIntent::Merge {
            updates: Vec::new(),
            rls_write_check: RlsWriteCheck::Predicate(org_a_filter),
            zero_ttls: Vec::new(),
        },
    )
    .await
    .expect("admit org-a");

    let after_ok = db
        .execute_sql("SELECT key FROM kv_docs", &[])
        .await
        .expect("select kv");
    assert_eq!(after_ok.rows.len(), 1);
}

#[tokio::test]
async fn op_scoped_rls_separates_read_and_write_predicates() {
    let db = open_mem().await;
    db.execute_sql(
        "CREATE COLLECTION audit (id TEXT PRIMARY KEY, org_id TEXT, body TEXT)",
        &[],
    )
    .await
    .expect("create");
    db.add_rls_policy(RlsPolicy::for_ops(
        "audit_select_only",
        "audit",
        vec![RlsOp::Select],
        Some("org_id = $auth.org_id".into()),
        None,
    ));
    db.add_rls_policy(RlsPolicy::for_ops(
        "audit_insert_role",
        "audit",
        vec![RlsOp::Insert],
        None,
        Some("$auth.roles CONTAINS 'writer' AND org_id = $auth.org_id".into()),
    ));

    // Reader without 'writer' role cannot insert, even for own org.
    db.set_auth_context(tenant_ctx("u-reader", "org-a"));
    assert!(
        db.execute_sql(
            "INSERT INTO audit (id, org_id, body) VALUES ('a1', 'org-a', 'nope')",
            &[],
        )
        .await
        .is_err()
    );

    // Writer can insert own org row and read it back.
    let mut writer = tenant_ctx("u-writer", "org-a");
    writer.roles.push("writer".into());
    db.set_auth_context(writer);
    db.execute_sql(
        "INSERT INTO audit (id, org_id, body) VALUES ('a1', 'org-a', 'ok')",
        &[],
    )
    .await
    .expect("writer insert");

    // Reader sees the org-a row.
    db.set_auth_context(tenant_ctx("u-reader", "org-a"));
    let rows = db
        .execute_sql("SELECT id FROM audit", &[])
        .await
        .expect("reader select");
    assert_eq!(rows.rows.len(), 1);
}

#[tokio::test]
async fn document_put_overwrite_and_delete_block_cross_tenant_access() {
    let db = open_mem().await;
    db.execute_sql(
        "CREATE COLLECTION docs (id TEXT PRIMARY KEY, org_id TEXT, body TEXT)",
        &[],
    )
    .await
    .expect("create");

    let mut b_doc = Document::new("d-b");
    b_doc.set("org_id", Value::String("org-b".into()));
    b_doc.set("body", Value::String("tenant-b-secret".into()));
    db.document_put("docs", b_doc).await.expect("seed b");

    let mut a_doc = Document::new("d-a");
    a_doc.set("org_id", Value::String("org-a".into()));
    a_doc.set("body", Value::String("tenant-a-own".into()));
    db.document_put("docs", a_doc).await.expect("seed a");

    db.add_rls_policy(RlsPolicy::new(
        "docs_tenant",
        "docs",
        "org_id = $auth.org_id",
    ));
    db.set_auth_context(tenant_ctx("user-a", "org-a"));

    // Tenant A cannot overwrite Tenant B's document by ID even with org_id='org-a'.
    let mut overwrite = Document::new("d-b");
    overwrite.set("org_id", Value::String("org-a".into()));
    overwrite.set("body", Value::String("hijacked".into()));
    assert!(db.document_put("docs", overwrite).await.is_err());

    // Tenant A cannot delete Tenant B's document by ID.
    assert!(db.document_delete("docs", "d-b").await.is_err());

    // Tenant A can delete its own document.
    db.document_delete("docs", "d-a")
        .await
        .expect("delete own doc");

    // Tenant B's document remains intact.
    db.set_auth_context(tenant_ctx("user-b", "org-b"));
    let kept = db
        .document_get("docs", "d-b")
        .await
        .expect("get b")
        .expect("still present");
    assert_eq!(
        kept.fields.get("body"),
        Some(&Value::String("tenant-b-secret".into()))
    );
}

#[test]
fn or_with_invalid_predicate_and_empty_policy_fail_closed() {
    let ctx = tenant_ctx("u1", "org-a");
    // Invalid syntax inside OR must fail closed even when the sibling branch is true.
    let bad_or = compile_predicate("$auth.org_id = 'org-a' OR ???", Some(&ctx));
    assert!(matches!(bad_or, Err(LiteError::AuthorizationDenied { .. })));

    // Missing claim inside OR still allows a valid true sibling branch.
    let missing_or = compile_predicate(
        "region = jwt_claim('custom.missing') OR $auth.org_id = 'org-a'",
        Some(&ctx),
    );
    assert!(missing_or.is_ok());

    // Empty policy defining neither using_expr nor with_check_expr must fail closed.
    let registry = crate::auth::RlsPolicyRegistry::new();
    let slot = crate::auth::AuthContextSlot::new();
    slot.set(ctx);
    registry.add(RlsPolicy::for_ops(
        "empty_policy",
        "secrets",
        vec![RlsOp::All],
        None,
        None,
    ));
    assert!(matches!(
        registry.compile_read_filters("secrets", &slot),
        Err(LiteError::AuthorizationDenied { .. })
    ));
}
