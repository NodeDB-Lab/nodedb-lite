//! §12.2 — Lite-side policy resolution: verifying that each `CompensationHint`
//! variant maps to the expected `PolicyResolution` from `CrdtEngine`.
//!
//! These tests are purely in-process — no Origin server needed.
//! `CrdtEngine::decide_reject_with_policy` decides the resolution and changes
//! no state. The database then commits the decided row change and retires
//! the delta when the decision says so.
//!
//! ## Policy resolution matrix (default / ephemeral policy)
//!
//! | CompensationHint        | Default policy          | Expected resolution             |
//! |-------------------------|-------------------------|---------------------------------|
//! | UniqueViolation         | RenameSuffix            | AutoResolved(RenamedField)      |
//! | ForeignKeyMissing       | CascadeDefer            | Deferred { retry_after_ms, .. } |
//! | IntegrityViolation      | (always Escalate)       | Escalate                        |
//! | PermissionDenied        | (catch-all Escalate)    | Escalate                        |
//! | RateLimited             | (catch-all Escalate)    | Escalate                        |
//! | SchemaViolation         | (catch-all Escalate)    | Escalate                        |
//! | Custom                  | (catch-all Escalate)    | Escalate                        |
//!
//! ## DLQ / Deferred / WebhookRequired support status (0.1.0 beta)
//!
//! | Path              | Supported?             | Decision                                    |
//! |-------------------|------------------------|---------------------------------------------|
//! | AutoResolved      | YES                    | Retire; keep or rename the row              |
//! | Deferred          | YES (in-memory queue)  | Keep the delta queued; keep the row         |
//! | Escalate (DLQ)    | YES (in-memory DLQ)    | Retire; roll the row back                   |
//! | WebhookRequired   | NO — Lite falls back   | The database rolls back and retires         |

use loro::LoroValue;
use nodedb_crdt::{CollectionPolicy, ConflictPolicy, PolicyResolution, ResolvedAction};
use nodedb_lite::engine::crdt::engine::CrdtEngine;
use nodedb_lite::engine::crdt::{RejectDecision, RejectRowChange};
use nodedb_types::sync::compensation::CompensationHint;

use crate::common::crdt_unit::queue_upsert;

// ── helpers ───────────────────────────────────────────────────────────────────

/// Create a `CrdtEngine` with a document already written and one pending delta.
///
/// Returns `(engine, mutation_id)`.
fn engine_with_pending(
    peer_id: u64,
    collection: &str,
    doc_id: &str,
    field: &str,
    value: &str,
) -> (CrdtEngine, u64) {
    let mut engine = CrdtEngine::new(peer_id).expect("create CrdtEngine");

    // Stage through a prepared unit and queue its delta so a PendingDelta exists.
    let mutation_id = queue_upsert(
        &mut engine,
        collection,
        doc_id,
        &[(field, LoroValue::String(value.into()))],
    );

    (engine, mutation_id)
}

/// Decide the rejection of `mutation_id` and check that the decision changed
/// no engine state.
fn decide(engine: &CrdtEngine, mutation_id: u64, hint: &CompensationHint) -> RejectDecision {
    let pending = engine.pending_count();
    let decision = engine
        .decide_reject_with_policy(mutation_id, hint)
        .expect("decide rejection")
        .expect("the delta is pending");
    assert_eq!(
        engine.pending_count(),
        pending,
        "a decision changes no state"
    );
    decision
}

/// Assert that `decision` auto-resolves and retires the delta.
fn assert_auto_resolved(decision: &RejectDecision) {
    assert!(
        matches!(decision.resolution, PolicyResolution::AutoResolved(_)),
        "expected AutoResolved, got {:?}",
        decision.resolution
    );
    assert!(decision.retire, "an auto-resolved delta retires");
}

/// Assert that `decision` defers, keeps the row and keeps the delta queued.
fn assert_deferred(decision: &RejectDecision) {
    assert!(
        matches!(decision.resolution, PolicyResolution::Deferred { .. }),
        "expected Deferred, got {:?}",
        decision.resolution
    );
    assert_eq!(decision.change, RejectRowChange::Keep);
    assert!(!decision.retire, "a deferred delta stays queued for retry");
}

/// Assert that `decision` escalates, rolls the row back and retires the delta.
fn assert_escalate(decision: &RejectDecision) {
    assert!(
        matches!(decision.resolution, PolicyResolution::Escalate { .. }),
        "expected Escalate, got {:?}",
        decision.resolution
    );
    assert_eq!(decision.change, RejectRowChange::Rollback);
    assert!(decision.retire, "an escalated delta retires");
}

// ── §12.2a — UniqueViolation + default (RenameSuffix) policy ─────────────────

/// `UniqueViolation` with the default `RenameSuffix` policy auto-resolves:
/// the field is renamed (appending `_1`) and the mutation retires from
/// pending deltas.
#[test]
fn unique_violation_rename_suffix_policy_auto_resolves() {
    let (engine, mutation_id) =
        engine_with_pending(4001, "users", "user-alice", "username", "alice");

    let hint = CompensationHint::UniqueViolation {
        field: "username".into(),
        conflicting_value: "alice".into(),
    };

    let decision = decide(&engine, mutation_id, &hint);
    assert_auto_resolved(&decision);
    assert_eq!(
        decision.change,
        RejectRowChange::Rename {
            field: "username".into(),
            value: "alice_1".into(),
        }
    );
}

// ── §12.2b — UniqueViolation + EscalateToDlq policy ─────────────────────────

/// When the collection policy for UNIQUE is `EscalateToDlq`, the hint
/// produces `Escalate` and the document rolls back locally.
#[test]
fn unique_violation_escalate_policy_returns_escalate() {
    let mut engine = CrdtEngine::new(4002).expect("create CrdtEngine");

    // Override the policy for this collection to EscalateToDlq for UNIQUE.
    let mut strict = CollectionPolicy::strict();
    strict.unique = ConflictPolicy::EscalateToDlq;
    engine.set_policy("strict_users", strict);

    let mutation_id = queue_upsert(
        &mut engine,
        "strict_users",
        "user-bob",
        &[("email", LoroValue::String("bob@example.com".into()))],
    );

    let hint = CompensationHint::UniqueViolation {
        field: "email".into(),
        conflicting_value: "bob@example.com".into(),
    };

    assert_escalate(&decide(&engine, mutation_id, &hint));
}

// ── §12.2c — ForeignKeyMissing + default (CascadeDefer) policy ───────────────

/// `ForeignKeyMissing` with the default `CascadeDefer` policy defers
/// the delta for retry. The delta stays in `pending_deltas` until the parent
/// arrives.
#[test]
fn foreign_key_missing_cascade_defer_returns_deferred() {
    let (engine, mutation_id) =
        engine_with_pending(4003, "posts", "post-1", "author_id", "user-orphan");

    let hint = CompensationHint::ForeignKeyMissing {
        referenced_id: "user-orphan".into(),
    };

    assert_deferred(&decide(&engine, mutation_id, &hint));
}

// ── §12.2d — IntegrityViolation always escalates ─────────────────────────────

/// `IntegrityViolation` is always escalated regardless of policy.
/// The document rolls back and the delta retires.
#[test]
fn integrity_violation_always_escalates() {
    let (engine, mutation_id) =
        engine_with_pending(4004, "crdt_test", "doc-corrupt", "data", "bad-bytes");

    assert_escalate(&decide(
        &engine,
        mutation_id,
        &CompensationHint::IntegrityViolation,
    ));
}

// ── §12.2e — PermissionDenied escalates (catch-all) ─────────────────────────

/// `PermissionDenied` hits the catch-all `_ => escalate()` branch in
/// `decide_reject_with_policy`.
#[test]
fn permission_denied_escalates_via_catchall() {
    let (engine, mutation_id) =
        engine_with_pending(4005, "secure_coll", "doc-denied", "field", "value");

    assert_escalate(&decide(
        &engine,
        mutation_id,
        &CompensationHint::PermissionDenied,
    ));
}

// ── §12.2f — RateLimited escalates (catch-all) ───────────────────────────────

/// `RateLimited` also hits the catch-all and escalates on Lite.
/// In 0.1.0 beta Origin does not send this hint back to the client.
#[test]
fn rate_limited_escalates_via_catchall() {
    let (engine, mutation_id) =
        engine_with_pending(4006, "high_freq", "doc-throttled", "counter", "42");

    let hint = CompensationHint::RateLimited {
        retry_after_ms: 5000,
    };
    assert_escalate(&decide(&engine, mutation_id, &hint));
}

// ── §12.2g — SchemaViolation escalates (catch-all) ───────────────────────────

/// `SchemaViolation` hits the catch-all and escalates on Lite.
/// In 0.1.0 beta Origin emits `Custom` for schema errors (not this variant),
/// so this test validates Lite's defensive fallback for future compatibility.
#[test]
fn schema_violation_escalates_via_catchall() {
    let (engine, mutation_id) = engine_with_pending(
        4007,
        "strict_schema",
        "doc-bad-field",
        "unknown_field",
        "val",
    );

    let hint = CompensationHint::SchemaViolation {
        field: "unknown_field".into(),
        reason: "field not in schema".into(),
    };
    assert_escalate(&decide(&engine, mutation_id, &hint));
}

// ── §12.2h — Custom escalates (catch-all) ────────────────────────────────────

/// `Custom` hits the catch-all and escalates on Lite.
/// Origin emits `Custom` for quota, surrogate, and unknown constraint errors.
#[test]
fn custom_hint_escalates_via_catchall() {
    let (engine, mutation_id) = engine_with_pending(4008, "any_coll", "doc-custom", "val", "x");

    let hint = CompensationHint::Custom {
        constraint: "quota".into(),
        detail: "tenant quota exceeded".into(),
    };
    assert_escalate(&decide(&engine, mutation_id, &hint));
}

// ── §12.2j — Full policy resolution matrix ───────────────────────────────────

/// Walk every `CompensationHint` variant that Origin can emit today
/// and assert the corresponding Lite `PolicyResolution`.
///
/// This is the policy-resolution matrix test. One engine per hint to
/// keep state isolation.
#[test]
fn policy_resolution_matrix() {
    struct Case {
        peer_id: u64,
        hint: CompensationHint,
        expected: &'static str,
    }

    let cases = [
        Case {
            peer_id: 5001,
            hint: CompensationHint::UniqueViolation {
                // Must match the field name upserted by engine_with_pending ("field").
                field: "field".into(),
                conflicting_value: "value".into(),
            },
            // Default policy = RenameSuffix → AutoResolved.
            expected: "AutoResolved",
        },
        Case {
            peer_id: 5002,
            hint: CompensationHint::ForeignKeyMissing {
                referenced_id: "missing-parent".into(),
            },
            // Default policy = CascadeDefer → Deferred.
            expected: "Deferred",
        },
        Case {
            peer_id: 5003,
            hint: CompensationHint::IntegrityViolation,
            expected: "Escalate",
        },
        Case {
            peer_id: 5004,
            hint: CompensationHint::PermissionDenied,
            expected: "Escalate",
        },
        Case {
            peer_id: 5005,
            hint: CompensationHint::RateLimited {
                retry_after_ms: 1000,
            },
            expected: "Escalate",
        },
        Case {
            peer_id: 5006,
            hint: CompensationHint::SchemaViolation {
                field: "f".into(),
                reason: "r".into(),
            },
            expected: "Escalate",
        },
        Case {
            peer_id: 5007,
            hint: CompensationHint::Custom {
                constraint: "c".into(),
                detail: "d".into(),
            },
            expected: "Escalate",
        },
    ];

    for case in &cases {
        let (engine, mutation_id) = engine_with_pending(
            case.peer_id,
            "matrix_coll",
            &format!("doc-{}", case.peer_id),
            "field",
            "value",
        );

        let decision = decide(&engine, mutation_id, &case.hint);
        let actual = match &decision.resolution {
            PolicyResolution::AutoResolved(_) => "AutoResolved",
            PolicyResolution::Deferred { .. } => "Deferred",
            PolicyResolution::Escalate { .. } => "Escalate",
            PolicyResolution::WebhookRequired { .. } => "WebhookRequired",
        };

        assert_eq!(
            actual, case.expected,
            "hint {:?}: expected {}, got {}",
            case.hint, case.expected, actual
        );
    }
}

// ── §12.2k — Deferred delta: local state must survive rejection ───────────────

/// When a delta is deferred (ForeignKeyMissing + CascadeDefer), the document
/// must still be readable in the Lite local state (optimistic write is retained).
///
/// This verifies that `Deferred` keeps the local document unchanged.
#[test]
fn deferred_rejection_retains_local_document() {
    let (engine, mutation_id) =
        engine_with_pending(5010, "posts", "post-deferred", "author_id", "user-future");

    let hint = CompensationHint::ForeignKeyMissing {
        referenced_id: "user-future".into(),
    };

    assert_deferred(&decide(&engine, mutation_id, &hint));

    // The document must still be readable after deferral.
    let doc = engine
        .read("posts", "post-deferred")
        .expect("document must exist after deferred rejection");

    let loro::LoroValue::Map(map) = &doc else {
        panic!("expected LoroValue::Map, got {doc:?}");
    };

    assert_eq!(
        map.get("author_id"),
        Some(&loro::LoroValue::String("user-future".into())),
        "optimistically written field must survive deferred rejection"
    );
}

// ── §12.2l — AutoResolved: local document state after rename ─────────────────

/// When `UniqueViolation` + `RenameSuffix` auto-resolves, the decision
/// renames the field of the live row to its value with `_1` appended.
#[test]
fn auto_resolved_unique_renames_field_in_local_state() {
    let (engine, mutation_id) =
        engine_with_pending(5011, "users", "user-renamed", "handle", "johndoe");

    let hint = CompensationHint::UniqueViolation {
        field: "handle".into(),
        conflicting_value: "johndoe".into(),
    };

    let decision = decide(&engine, mutation_id, &hint);

    match &decision.resolution {
        PolicyResolution::AutoResolved(ResolvedAction::RenamedField { field, new_value }) => {
            assert_eq!(field, "handle");
            assert_eq!(new_value, "johndoe_1");
        }
        other => panic!("unexpected resolution for UniqueViolation+RenameSuffix: {other:?}"),
    }
    assert_eq!(
        decision.change,
        RejectRowChange::Rename {
            field: "handle".into(),
            value: "johndoe_1".into(),
        }
    );
}

/// A row without the conflicting field has nothing to rename, so the
/// decision escalates and rolls the row back.
#[test]
fn unique_violation_on_an_absent_field_escalates() {
    let (engine, mutation_id) =
        engine_with_pending(5012, "users", "user-no-handle", "email", "a@example.com");

    let hint = CompensationHint::UniqueViolation {
        field: "handle".into(),
        conflicting_value: "johndoe".into(),
    };

    assert_escalate(&decide(&engine, mutation_id, &hint));
}
