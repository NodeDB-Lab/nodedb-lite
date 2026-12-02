//! Violations reported for a delta Origin rejected.
//!
//! `CrdtEngine::decide_reject_with_policy` reports them in the
//! `PolicyResolution` it returns.

use nodedb_crdt::validator::Violation;
use nodedb_types::sync::compensation::CompensationHint;

/// Map the wire-level rejection reason (`nodedb_types::sync::compensation::
/// CompensationHint`, sent from Origin to edge) to the CRDT validator's own
/// remediation-hint type (`nodedb_crdt::CompensationHint`, i.e.
/// `nodedb_crdt::dead_letter::CompensationHint`). The two enums model
/// different concerns — one is "why was this rejected", the other is "what
/// the caller does about it" — so there is no lossless 1:1 variant
/// correspondence. Each arm below picks the closest remediation action,
/// mirroring the mapping `nodedb_crdt::constraint_checks` itself uses
/// (`RetryWithDifferentValue` for UNIQUE, `CreateReferencedRow` for FK,
/// `ProvideRequiredField` for NOT NULL); anything that doesn't fit the
/// target shape is folded into `reason`/`detail` text instead of dropped.
fn to_crdt_hint(hint: &CompensationHint) -> nodedb_crdt::CompensationHint {
    match hint {
        CompensationHint::UniqueViolation {
            field,
            conflicting_value,
        } => nodedb_crdt::CompensationHint::RetryWithDifferentValue {
            field: field.clone(),
            conflicting_value: conflicting_value.clone(),
            suggestion: format!("{conflicting_value}_1"),
        },
        CompensationHint::ForeignKeyMissing { referenced_id } => {
            nodedb_crdt::CompensationHint::CreateReferencedRow {
                // The wire hint carries only the missing id, not the
                // referenced collection name — left empty rather than guessed.
                ref_collection: String::new(),
                ref_key: referenced_id.clone(),
                missing_value: referenced_id.clone(),
            }
        }
        CompensationHint::PermissionDenied => nodedb_crdt::CompensationHint::ManualIntervention {
            reason: "permission denied by Origin".to_string(),
        },
        CompensationHint::RateLimited { retry_after_ms } => {
            nodedb_crdt::CompensationHint::ManualIntervention {
                reason: format!("rate limited; retry after {retry_after_ms}ms"),
            }
        }
        CompensationHint::SchemaViolation { field, reason } => {
            nodedb_crdt::CompensationHint::ManualIntervention {
                reason: format!("schema violation on field `{field}`: {reason}"),
            }
        }
        CompensationHint::Custom { constraint, detail } => {
            nodedb_crdt::CompensationHint::ManualIntervention {
                reason: format!("{constraint}: {detail}"),
            }
        }
        CompensationHint::IntegrityViolation => nodedb_crdt::CompensationHint::ManualIntervention {
            reason: "delta integrity check failed (CRC32C mismatch)".to_string(),
        },
        CompensationHint::Retry { retry_after_ms } => {
            nodedb_crdt::CompensationHint::ManualIntervention {
                reason: format!("transient rejection; retry after {retry_after_ms}ms"),
            }
        }
        // `#[non_exhaustive]` on the wire enum: fold any future variant into
        // the generic manual-intervention bucket rather than failing to compile.
        _ => nodedb_crdt::CompensationHint::ManualIntervention {
            reason: hint.to_string(),
        },
    }
}

/// Build the single-violation list carried by `PolicyResolution` variants
/// that report `violations`. Lite only ever validates one delta at a time
/// (one `CompensationHint` per rejection), so the list always has length 1.
pub(super) fn violation_from_hint(hint: &CompensationHint) -> Vec<Violation> {
    vec![Violation {
        constraint_name: format!("{hint:?}"),
        reason: hint.to_string(),
        hint: to_crdt_hint(hint),
    }]
}
