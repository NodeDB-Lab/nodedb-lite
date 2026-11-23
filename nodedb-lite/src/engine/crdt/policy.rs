//! Conflict resolution policy execution for rejected CRDT deltas.
//!
//! When Origin rejects a delta (e.g., UNIQUE violation), the policy
//! registry determines the appropriate local action: auto-rename,
//! defer for retry, escalate to DLQ, or overwrite.

use nodedb_crdt::PolicyResolution;
use nodedb_crdt::validator::Violation;
use nodedb_types::sync::compensation::CompensationHint;

use super::engine::CrdtEngine;
use super::policy_decision::{RejectDecision, RejectRowChange};

/// Map the wire-level rejection reason (`nodedb_types::sync::compensation::
/// CompensationHint`, sent from Origin to edge) to the CRDT validator's own
/// remediation-hint type (`nodedb_crdt::CompensationHint`, i.e.
/// `nodedb_crdt::dead_letter::CompensationHint`). The two enums model
/// different concerns — one is "why was this rejected", the other is "what
/// should the caller do about it" — so there is no lossless 1:1 variant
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

impl CrdtEngine {
    /// Reject a delta using the registered conflict resolution policy.
    ///
    /// Instead of blindly deleting the document, consults the `PolicyRegistry`
    /// to determine the appropriate action based on the `CompensationHint`:
    ///
    /// - **UniqueViolation + RenameSuffix policy** → auto-rename field, re-upsert
    /// - **ForeignKey + CascadeDefer policy** → return Deferred (caller should retry)
    /// - **EscalateToDlq** → return Escalate (caller routes to DLQ)
    /// - **LastWriterWins** → accept the incoming write (overwrite)
    /// - **IntegrityViolation** → always delete (data corruption, no auto-resolve)
    ///
    /// Returns the `PolicyResolution` so the caller knows what action was taken.
    pub fn reject_delta_with_policy(
        &mut self,
        mutation_id: u64,
        hint: &CompensationHint,
    ) -> Result<Option<PolicyResolution>, crate::error::LiteError> {
        let Some(decision) = self.decide_reject_with_policy(mutation_id, hint)? else {
            return Ok(None);
        };
        let RejectDecision {
            collection,
            document_id,
            mut resolution,
            change,
            mut retire,
        } = decision;
        match change {
            RejectRowChange::Keep => {}
            RejectRowChange::Rollback => self.delete_local_row(&collection, &document_id),
            RejectRowChange::Rename { field, value } => {
                let renamed = self.states.get(&collection).map(|state| {
                    state.set_fields(
                        &collection,
                        &document_id,
                        &[(field.as_str(), loro::LoroValue::String(value.into()))],
                    )
                });
                if !matches!(renamed, Some(Ok(_))) {
                    resolution = PolicyResolution::Escalate {
                        violations: violation_from_hint(hint),
                    };
                    self.delete_local_row(&collection, &document_id);
                    retire = true;
                }
            }
        }
        if retire
            && let Some(position) = self
                .pending_deltas
                .iter()
                .position(|delta| delta.mutation_id == mutation_id)
        {
            drop(self.remove_pending_at(position));
        }
        // A rename or a rollback changed the row. Its index entries follow.
        self.sync_indexes(&collection, [document_id.as_str()])?;

        Ok(Some(resolution))
    }

    /// Best-effort local removal of a row from its own collection's document.
    /// A collection with no document has nothing to roll back.
    fn delete_local_row(&self, collection: &str, doc_id: &str) {
        if let Some(state) = self.states.get(collection) {
            let _ = state.delete(collection, doc_id);
        }
    }
}
