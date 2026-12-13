//! Sync faults the application must act on.
//!
//! The sync loop runs in the background, so a refusal it cannot resolve
//! itself is held here. The application reads it through
//! [`SyncClient::sync_faults`](super::SyncClient::sync_faults).

use std::collections::BTreeMap;

use nodedb_types::sync::wire::{
    CollectionSchemaRefusal, ShapeSnapshotRefusal, SyncWireVersionMismatch,
};

/// A sync condition no retry clears. The application must act on it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SyncFault {
    /// Origin refused the collection's announce with a permanent refusal.
    /// Its CRDT deltas stay queued and unsent until an announce succeeds.
    #[error(
        "Origin refused sync of collection '{collection}' ({refusal:?}): {detail}; \
         fix the cause, then restart sync to announce the collection again"
    )]
    CollectionRefused {
        collection: String,
        refusal: CollectionSchemaRefusal,
        detail: String,
    },
    /// Origin refused a shape subscribe or resync with a permanent refusal.
    /// No retry in this session clears it. A `PolicyRefused`,
    /// `InvalidPredicate` or `InvalidCollection` shape is dropped locally: a
    /// re-subscribe fails the same way. Any other refused shape stays, and
    /// the next connect subscribes it again. An empty `shape_id` names a
    /// request whose body Origin failed to decode.
    #[error(
        "Origin refused shape '{shape_id}' ({refusal:?}): {detail}; fix the cause, then \
         subscribe the shape again"
    )]
    ShapeRefused {
        shape_id: String,
        refusal: ShapeSnapshotRefusal,
        detail: String,
    },
    /// Origin asked for a fresh token, and the sync config holds no token
    /// provider to fetch one.
    #[error(
        "the sync token expires in {expires_in_secs}s and the sync config has no token \
         provider; restart sync with a fresh token, or set one with \
         SyncConfig::with_token_provider"
    )]
    TokenRefreshUnavailable { expires_in_secs: u64 },
    /// Origin speaks another sync wire version. The sync loop stops.
    #[error(transparent)]
    WireVersion(#[from] SyncWireVersionMismatch),
}

/// The faults a client holds, at most one of each kind per subject.
#[derive(Debug, Default)]
pub(super) struct SyncFaults {
    /// Permanent announce refusals, by collection name.
    refused: BTreeMap<String, (CollectionSchemaRefusal, String)>,
    /// Shape refusals no retry in this session clears, by shape ID.
    refused_shapes: BTreeMap<String, (ShapeSnapshotRefusal, String)>,
    /// Seconds to expiry from the last refresh hint no provider could serve.
    token: Option<u64>,
    /// The version mismatch of the last refused handshake.
    wire: Option<SyncWireVersionMismatch>,
}

impl SyncFaults {
    pub(super) fn refuse_collection(
        &mut self,
        collection: &str,
        refusal: CollectionSchemaRefusal,
        detail: &str,
    ) {
        self.refused
            .insert(collection.to_string(), (refusal, detail.to_string()));
    }

    pub(super) fn clear_collection(&mut self, collection: &str) {
        self.refused.remove(collection);
    }

    pub(super) fn refuse_shape(
        &mut self,
        shape_id: &str,
        refusal: ShapeSnapshotRefusal,
        detail: &str,
    ) {
        self.refused_shapes
            .insert(shape_id.to_string(), (refusal, detail.to_string()));
    }

    pub(super) fn clear_shape(&mut self, shape_id: &str) {
        self.refused_shapes.remove(shape_id);
    }

    pub(super) fn set_token(&mut self, expires_in_secs: u64) {
        self.token = Some(expires_in_secs);
    }
    pub(super) fn clear_token(&mut self) {
        self.token = None;
    }

    pub(super) fn set_wire(&mut self, mismatch: SyncWireVersionMismatch) {
        self.wire = Some(mismatch);
    }

    pub(super) fn wire(&self) -> Option<SyncWireVersionMismatch> {
        self.wire
    }

    /// An accepted handshake clears the session faults: the token and wire
    /// version it carried are good. Collection refusals stay until the next
    /// announce answer for the collection.
    pub(super) fn clear_session(&mut self) {
        self.token = None;
        self.wire = None;
    }

    pub(super) fn all(&self) -> Vec<SyncFault> {
        let mut faults: Vec<SyncFault> = self
            .refused
            .iter()
            .map(
                |(collection, (refusal, detail))| SyncFault::CollectionRefused {
                    collection: collection.clone(),
                    refusal: *refusal,
                    detail: detail.clone(),
                },
            )
            .collect();
        faults.extend(
            self.refused_shapes
                .iter()
                .map(|(shape_id, (refusal, detail))| SyncFault::ShapeRefused {
                    shape_id: shape_id.clone(),
                    refusal: *refusal,
                    detail: detail.clone(),
                }),
        );
        if let Some(expires_in_secs) = self.token {
            faults.push(SyncFault::TokenRefreshUnavailable { expires_in_secs });
        }
        if let Some(mismatch) = self.wire {
            faults.push(SyncFault::WireVersion(mismatch));
        }
        faults
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_session_clear_keeps_collection_refusals() {
        let mut faults = SyncFaults::default();
        faults.refuse_collection("orders", CollectionSchemaRefusal::NotFound, "gone");
        faults.set_token(30);
        faults.set_wire(SyncWireVersionMismatch {
            client: 1,
            server: 2,
        });
        assert_eq!(faults.all().len(), 3);

        faults.clear_session();
        assert_eq!(
            faults.all(),
            vec![SyncFault::CollectionRefused {
                collection: "orders".into(),
                refusal: CollectionSchemaRefusal::NotFound,
                detail: "gone".into(),
            }]
        );
        faults.clear_collection("orders");
        assert!(faults.all().is_empty());
    }
}
