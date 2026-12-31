// SPDX-License-Identifier: Apache-2.0

//! Unit tests for fail-closed RLS admission during remote CRDT imports.

use std::collections::HashMap;

use loro::LoroValue;

use crate::auth::{AuthContext, AuthContextSlot, RlsPolicy, RlsPolicyRegistry};
use crate::error::LiteError;

use super::test_support::{crdt_memory, publish};
use super::types::CrdtEngine;

fn auth_for(sub: &str, org_id: &str) -> AuthContext {
    AuthContext {
        sub: Some(sub.into()),
        org_id: Some(org_id.into()),
        roles: Vec::new(),
        permissions: Vec::new(),
        act: None,
        impersonated_by: None,
        custom: HashMap::new(),
    }
}

fn export_doc(org_id: &str, owner_id: &str, title: &str) -> Vec<u8> {
    let mut origin = CrdtEngine::new(99).expect("origin");
    origin
        .upsert(
            "notes",
            "n1",
            &[
                ("org_id", LoroValue::String(org_id.into())),
                ("owner_id", LoroValue::String(owner_id.into())),
                ("title", LoroValue::String(title.into())),
            ],
        )
        .expect("upsert");
    origin.export_snapshot("notes").expect("export")
}

#[test]
fn remote_import_enforces_rls_and_fails_closed_without_auth() {
    let delta = export_doc("org-a", "user-1", "secret");

    let auth = AuthContextSlot::new();
    let policies = RlsPolicyRegistry::new();
    policies.add(RlsPolicy::new(
        "notes_tenant",
        "notes",
        "org_id = $auth.org_id AND owner_id = $auth.id",
    ));

    let mut target = CrdtEngine::new(2).expect("target");
    target.set_rls(auth.clone(), policies.clone());

    // No AuthContext -> fail closed.
    assert!(matches!(
        target.prepare_remote_import("notes", &delta, crdt_memory()),
        Err(LiteError::AuthorizationDenied { .. })
    ));
    assert!(!target.exists("notes", "n1"));

    // Mismatched AuthContext -> rejected and fork dropped.
    auth.set(auth_for("user-1", "org-b"));
    assert!(matches!(
        target.prepare_remote_import("notes", &delta, crdt_memory()),
        Err(LiteError::AuthorizationDenied { .. })
    ));
    assert!(!target.exists("notes", "n1"));

    // Matching AuthContext -> admitted and published.
    auth.set(auth_for("user-1", "org-a"));
    let unit = target
        .prepare_remote_import("notes", &delta, crdt_memory())
        .expect("matching remote import admitted");
    publish(&mut target, unit);
    assert!(target.exists("notes", "n1"));
}

#[test]
fn local_import_and_unprotected_collections_bypass_remote_rls() {
    let delta = export_doc("org-x", "user-x", "local-note");

    let auth = AuthContextSlot::new();
    let policies = RlsPolicyRegistry::new();
    policies.add(RlsPolicy::new(
        "notes_tenant",
        "notes",
        "org_id = $auth.org_id",
    ));

    let mut target = CrdtEngine::new(3).expect("target");
    target.set_rls(auth, policies);

    // ImportKind::Local is unaffected even with no AuthContext installed.
    let unit = target
        .prepare_local_import("notes", &delta, crdt_memory())
        .expect("local import bypasses remote RLS");
    publish(&mut target, unit);
    assert!(target.exists("notes", "n1"));

    // Collections without RLS policies remain unaffected.
    let mut origin = CrdtEngine::new(100).expect("origin");
    origin
        .upsert(
            "public_docs",
            "p1",
            &[("title", LoroValue::String("hi".into()))],
        )
        .expect("upsert");
    let pub_delta = origin.export_snapshot("public_docs").expect("export");
    let pub_unit = target
        .prepare_remote_import("public_docs", &pub_delta, crdt_memory())
        .expect("unprotected collection admitted");
    publish(&mut target, pub_unit);
    assert!(target.exists("public_docs", "p1"));
}

fn export_doc_from(peer_id: u64, org_id: &str, owner_id: &str, title: &str) -> Vec<u8> {
    let mut origin = CrdtEngine::new(peer_id).expect("origin");
    origin
        .upsert(
            "notes",
            "n1",
            &[
                ("org_id", LoroValue::String(org_id.into())),
                ("owner_id", LoroValue::String(owner_id.into())),
                ("title", LoroValue::String(title.into())),
            ],
        )
        .expect("upsert");
    origin.export_snapshot("notes").expect("export")
}

#[test]
fn remote_import_refuses_overwriting_another_orgs_row() {
    let seed = export_doc_from(99, "org-b", "user-b", "owned-by-b");
    let takeover = export_doc_from(101, "org-a", "user-a", "stolen-by-a");

    let auth = AuthContextSlot::new();
    let policies = RlsPolicyRegistry::new();
    policies.add(RlsPolicy::new(
        "notes_tenant",
        "notes",
        "org_id = $auth.org_id",
    ));

    let mut target = CrdtEngine::new(4).expect("target");
    target.set_rls(auth.clone(), policies);

    // Seed row owned by org-b.
    auth.set(auth_for("user-b", "org-b"));
    let unit = target
        .prepare_remote_import("notes", &seed, crdt_memory())
        .expect("org-b seed admitted");
    publish(&mut target, unit);

    // org-a attempts to overwrite org-b's row by setting org_id = 'org-a'.
    auth.set(auth_for("user-a", "org-a"));
    assert!(matches!(
        target.prepare_remote_import("notes", &takeover, crdt_memory()),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Existing row remains owned by org-b.
    let doc = target.read_document("notes", "n1").expect("row stays");
    let LoroValue::Map(map) = doc else {
        panic!("expected map");
    };
    assert_eq!(map.get("org_id"), Some(&LoroValue::String("org-b".into())));
    assert_eq!(
        map.get("title"),
        Some(&LoroValue::String("owned-by-b".into()))
    );

    // Control: org-b updating its own row still succeeds.
    auth.set(auth_for("user-b", "org-b"));
    let ok_delta = export_doc_from(102, "org-b", "user-b", "updated-by-b");
    let ok_unit = target
        .prepare_remote_import("notes", &ok_delta, crdt_memory())
        .expect("org-b self-update admitted");
    publish(&mut target, ok_unit);
}

#[test]
fn remote_import_refuses_insert_only_caller_overwriting_existing_row() {
    use crate::auth::RlsOp;

    let seed = export_doc_from(201, "org-b", "inserter", "orig");
    let overwrite = export_doc_from(202, "org-b", "inserter", "clobbered");

    let auth = AuthContextSlot::new();
    let policies = RlsPolicyRegistry::new();
    policies.add(RlsPolicy::for_ops(
        "notes_ins",
        "notes",
        vec![RlsOp::Insert],
        None,
        Some("org_id = $auth.org_id".into()),
    ));
    policies.add(RlsPolicy::for_ops(
        "notes_upd",
        "notes",
        vec![RlsOp::Update],
        Some("org_id = $auth.org_id AND owner_id = $auth.id AND $auth.id = 'editor'".into()),
        Some("org_id = $auth.org_id AND owner_id = $auth.id AND $auth.id = 'editor'".into()),
    ));

    let mut target = CrdtEngine::new(5).expect("target");
    target.set_rls(auth.clone(), policies);

    // Seed row as INSERT-only caller.
    auth.set(auth_for("inserter", "org-b"));
    let unit = target
        .prepare_remote_import("notes", &seed, crdt_memory())
        .expect("initial insert admitted");
    publish(&mut target, unit);

    // Same INSERT-only caller cannot overwrite the existing row via remote import.
    assert!(matches!(
        target.prepare_remote_import("notes", &overwrite, crdt_memory()),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    let doc = target.read_document("notes", "n1").expect("row stays");
    let LoroValue::Map(map) = doc else {
        panic!("expected map");
    };
    assert_eq!(map.get("title"), Some(&LoroValue::String("orig".into())));
}
