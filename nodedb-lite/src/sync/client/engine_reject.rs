//! Origin's terminal refusal of one engine write.
//!
//! An engine ack carries a refusal as the text of Origin's violation. Lite
//! retires the refused write, then reports it to the application as a
//! compensation event, as it reports a rejected delta.

use nodedb_types::sync::compensation::CompensationHint;
use nodedb_types::sync::wire::EngineKind;

use super::state::SyncClient;
use crate::sync::compensation::CompensationEvent;

/// The violation text of a refusal for a missing grant, a blacklist, an
/// account status, a write policy or a permission-tree level.
const PERMISSION_DENIED: &str = "permission_denied";

/// The violation text of an RLS policy refusal, before the policy name.
const RLS_POLICY_PREFIX: &str = "rls_policy:";

/// The violation text of an expired token.
const TOKEN_EXPIRED: &str = "token_expired";

/// The violation text of an unauthenticated session refusal.
const UNAUTHENTICATED: &str = "unauthenticated";

/// The constraint a refusal names when its text has no `<kind>:` prefix.
const REJECTED: &str = "rejected";

/// One engine write Origin refused for good.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EngineRejection<'a> {
    /// The engine stream the write travelled on.
    pub engine: EngineKind,
    /// The write's batch ID.
    pub batch_id: u64,
    /// The collection the write targeted.
    pub collection: &'a str,
    /// The document the write names. Empty for a batch of rows.
    pub document_id: &'a str,
    /// Origin's refusal text.
    pub reason: &'a str,
}

impl SyncClient {
    /// Report `rejection` to the application. Call it once the refused
    /// write is retired.
    pub(crate) fn surface_engine_rejection(&self, rejection: EngineRejection<'_>) {
        self.compensation.dispatch(CompensationEvent {
            engine: rejection.engine,
            mutation_id: rejection.batch_id,
            collection: rejection.collection.to_owned(),
            document_id: rejection.document_id.to_owned(),
            hint: rejection_hint(rejection.reason),
        });
    }

    /// Pause outbound push when Origin's refusal indicates an auth failure
    /// (`token_expired`, `unauthenticated`, or `permission_denied` / `rls_policy:*`
    /// when a `token_provider` is configured).
    pub(crate) async fn pause_if_auth_rejected(&self, reason: &str) {
        if reason == TOKEN_EXPIRED || reason == UNAUTHENTICATED {
            self.pause_for_auth().await;
            return;
        }
        if (reason == PERMISSION_DENIED || reason.starts_with(RLS_POLICY_PREFIX))
            && self.config.token_provider.is_some()
        {
            self.pause_for_auth().await;
        }
    }
}

/// The hint for Origin's refusal text `reason`.
///
/// Origin writes a violation as `<kind>` or `<kind>:<detail>`. A grant,
/// policy or token refusal becomes `PermissionDenied`, as Origin's own hint
/// for those violations does. Any other refusal becomes a `Custom` hint
/// named by its kind, so `collection_not_found:<name>` names the missing
/// collection.
fn rejection_hint(reason: &str) -> CompensationHint {
    if reason == PERMISSION_DENIED
        || reason == TOKEN_EXPIRED
        || reason.starts_with(RLS_POLICY_PREFIX)
    {
        return CompensationHint::PermissionDenied;
    }
    match reason.split_once(':') {
        Some((constraint, detail)) => CompensationHint::Custom {
            constraint: constraint.to_owned(),
            detail: detail.to_owned(),
        },
        None => CompensationHint::Custom {
            constraint: REJECTED.to_owned(),
            detail: reason.to_owned(),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use nodedb_types::sync::violation::ViolationType;

    use super::*;
    use crate::sync::client::SyncConfig;

    /// Origin's hint and Lite's hint agree for the refusals Origin answers
    /// a sequenced push with.
    #[test]
    fn a_refusal_text_maps_to_origins_hint() {
        for violation in [
            ViolationType::PermissionDenied,
            ViolationType::CollectionNotFound {
                collection: "orders".into(),
            },
            ViolationType::RlsPolicyViolation {
                policy_name: "own_rows".into(),
            },
            ViolationType::TokenExpired,
        ] {
            assert_eq!(
                rejection_hint(&violation.to_string()),
                violation.to_compensation_hint(),
                "{violation:?}"
            );
        }
        assert_eq!(
            rejection_hint("row refused"),
            CompensationHint::Custom {
                constraint: "rejected".into(),
                detail: "row refused".into(),
            }
        );
    }

    #[test]
    fn a_surfaced_rejection_reaches_the_compensation_handler() {
        let client = SyncClient::new(SyncConfig::new("ws://unused", "unused"));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        client.set_compensation_handler(Arc::new(move |event: CompensationEvent| {
            sink.lock().expect("events").push(event);
        }));
        client.surface_engine_rejection(EngineRejection {
            engine: EngineKind::Kv,
            batch_id: 4,
            collection: "rows",
            document_id: "key",
            reason: "collection_not_found:rows",
        });
        let seen = seen.lock().expect("events");
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].engine, EngineKind::Kv);
        assert_eq!(seen[0].mutation_id, 4);
        assert_eq!(seen[0].collection, "rows");
        assert_eq!(seen[0].document_id, "key");
        assert_eq!(
            seen[0].hint,
            CompensationHint::Custom {
                constraint: "collection_not_found".into(),
                detail: "rows".into(),
            }
        );
    }

    #[tokio::test]
    async fn pause_if_auth_rejected_pauses_on_auth_reasons_only() {
        let no_provider = SyncClient::new(SyncConfig::new("ws://unused", "jwt"));
        no_provider
            .pause_if_auth_rejected("collection_not_found:orders")
            .await;
        assert!(!no_provider.is_push_paused_for_auth().await);

        // Per-resource permission_denied without token_provider does not freeze push.
        no_provider
            .pause_if_auth_rejected("permission_denied")
            .await;
        assert!(!no_provider.is_push_paused_for_auth().await);

        // Session-level token_expired / unauthenticated always pauses.
        no_provider.pause_if_auth_rejected("token_expired").await;
        assert!(no_provider.is_push_paused_for_auth().await);

        let unauth = SyncClient::new(SyncConfig::new("ws://unused", "jwt"));
        unauth.pause_if_auth_rejected("unauthenticated").await;
        assert!(unauth.is_push_paused_for_auth().await);

        // With token_provider, permission_denied and rls_policy:* also pause.
        let provider: crate::sync::client::config::TokenProvider =
            Arc::new(|| Box::pin(async { Some("fresh".into()) }));
        let with_provider = SyncClient::new(
            SyncConfig::new("ws://unused", "jwt").with_token_provider(provider, 3600),
        );
        with_provider
            .pause_if_auth_rejected("collection_not_found:orders")
            .await;
        assert!(!with_provider.is_push_paused_for_auth().await);

        with_provider
            .pause_if_auth_rejected("permission_denied")
            .await;
        assert!(with_provider.is_push_paused_for_auth().await);

        let rls = SyncClient::new(
            SyncConfig::new("ws://unused", "jwt")
                .with_token_provider(Arc::new(|| Box::pin(async { Some("fresh".into()) })), 3600),
        );
        rls.pause_if_auth_rejected("rls_policy:own_rows").await;
        assert!(rls.is_push_paused_for_auth().await);
    }
}
