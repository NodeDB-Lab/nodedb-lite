// SPDX-License-Identifier: BUSL-1.1

//! The decision a conflict policy makes for a rejected delta, without applying it.
//!
//! A caller applies the row change through its own write path. The database
//! stages it with the row's history and derived indexes in one commit.

use nodedb_crdt::{ConflictPolicy, PolicyResolution, ResolvedAction};
use nodedb_types::sync::compensation::CompensationHint;

use super::engine::CrdtEngine;
use super::policy::violation_from_hint;
use crate::error::LiteError;

/// What a policy resolution does to the rejected row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectRowChange {
    /// The row stays as it stands.
    Keep,
    /// The row returns to its state before the rejected delta.
    Rollback,
    /// The named field takes `value`. Every other field stays.
    Rename { field: String, value: String },
}

/// A policy decision for one rejected delta.
#[derive(Debug, Clone)]
pub struct RejectDecision {
    pub collection: String,
    pub document_id: String,
    pub resolution: PolicyResolution,
    pub change: RejectRowChange,
    /// Whether the rejected delta leaves the pending queue.
    pub retire: bool,
}

impl CrdtEngine {
    /// Decide how the registered policy resolves the rejection of pending
    /// delta `mutation_id`, without changing any state.
    ///
    /// - UniqueViolation with RenameSuffix renames the conflicting field.
    ///   A row without that field escalates instead.
    /// - CascadeDefer defers and keeps the delta queued.
    /// - LastWriterWins keeps the row.
    /// - EscalateToDlq, IntegrityViolation and every other refusal escalate,
    ///   and the row rolls back.
    ///
    /// Returns `None` when no pending delta has the id.
    pub fn decide_reject_with_policy(
        &self,
        mutation_id: u64,
        hint: &CompensationHint,
    ) -> Result<Option<RejectDecision>, LiteError> {
        let Some(delta) = self
            .pending_deltas
            .iter()
            .find(|delta| delta.mutation_id == mutation_id)
        else {
            return Ok(None);
        };
        self.check_preparation_lease(&delta.collection)?;
        let collection = delta.collection.clone();
        let document_id = delta.document_id.clone();
        let policy = self.policies.get_owned(&collection);
        let escalate = || {
            (
                PolicyResolution::Escalate {
                    violations: violation_from_hint(hint),
                },
                RejectRowChange::Rollback,
            )
        };
        let (resolution, change) = match hint {
            CompensationHint::UniqueViolation { field, .. } => match &policy.unique {
                ConflictPolicy::LastWriterWins => (
                    PolicyResolution::AutoResolved(ResolvedAction::OverwriteExisting),
                    RejectRowChange::Keep,
                ),
                ConflictPolicy::RenameSuffix => {
                    match self.renamed_value(&collection, &document_id, field) {
                        Some(value) => (
                            PolicyResolution::AutoResolved(ResolvedAction::RenamedField {
                                field: field.clone(),
                                new_value: value.clone(),
                            }),
                            RejectRowChange::Rename {
                                field: field.clone(),
                                value,
                            },
                        ),
                        None => escalate(),
                    }
                }
                ConflictPolicy::CascadeDefer { max_retries, .. } => (
                    PolicyResolution::Deferred {
                        retry_after_ms: 1000,
                        attempt: 1.min(*max_retries),
                        violations: violation_from_hint(hint),
                    },
                    RejectRowChange::Keep,
                ),
                ConflictPolicy::EscalateToDlq | ConflictPolicy::Custom { .. } => escalate(),
            },
            CompensationHint::ForeignKeyMissing { .. } => match &policy.foreign_key {
                ConflictPolicy::CascadeDefer {
                    max_retries,
                    ttl_secs,
                } => (
                    PolicyResolution::Deferred {
                        retry_after_ms: (*ttl_secs * 1000 / (*max_retries).max(1) as u64).max(1000),
                        attempt: 1,
                        violations: violation_from_hint(hint),
                    },
                    RejectRowChange::Keep,
                ),
                ConflictPolicy::LastWriterWins => (
                    PolicyResolution::AutoResolved(ResolvedAction::OverwriteExisting),
                    RejectRowChange::Keep,
                ),
                ConflictPolicy::RenameSuffix
                | ConflictPolicy::Custom { .. }
                | ConflictPolicy::EscalateToDlq => escalate(),
            },
            _ => escalate(),
        };
        let retire = match &resolution {
            PolicyResolution::Escalate { .. } | PolicyResolution::AutoResolved(_) => true,
            PolicyResolution::Deferred { .. } | PolicyResolution::WebhookRequired { .. } => false,
        };
        Ok(Some(RejectDecision {
            collection,
            document_id,
            resolution,
            change,
            retire,
        }))
    }

    /// The suffixed value RenameSuffix gives `field` of the live row.
    fn renamed_value(&self, collection: &str, document_id: &str, field: &str) -> Option<String> {
        let row = self
            .states
            .get(collection)?
            .read_row(collection, document_id)?;
        let loro::LoroValue::Map(map) = &row else {
            return None;
        };
        let current = match map.get(field)? {
            loro::LoroValue::String(value) => value.to_string(),
            loro::LoroValue::I64(value) => value.to_string(),
            loro::LoroValue::Double(value) => value.to_string(),
            other => format!("{other:?}"),
        };
        Some(format!("{current}_1"))
    }
}
