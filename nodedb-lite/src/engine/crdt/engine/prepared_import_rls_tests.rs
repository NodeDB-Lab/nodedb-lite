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
