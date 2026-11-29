//! Row push refusals waiting to go back to Origin.
//!
//! When this replica refuses a `RowPush`, the dispatch loop queues a
//! `RowPushReject` here. The push loop drains the queue each tick and sends
//! every refusal, so Origin records the row this replica does not hold.
//!
//! Origin also sends admin notices as row pushes of a definition family's
//! pseudo-collection. A refusal that names a family makes Origin send the
//! family's full current set as a `CollectionResync`.
//!
//! A `RowPush` whose body does not decode names no row Lite can apply.
//! Origin does not send a row push again. When the body's leading fields
//! still name a definition family, the refusal names that family. Otherwise
//! no refusal can go back. So Lite asks Origin for a resync of every
//! document shape it holds, and the snapshots bring the row back. An admin
//! notice that names no readable family is recovered by the resync of every
//! family Origin sends on each admin connect.

use nodedb_query::msgpack_scan::{array_header, read_str, skip_value};
use nodedb_types::error::{ErrorDetails, NodeDbError};
use nodedb_types::sync::shape::ShapeType;
use nodedb_types::sync::wire::{
    ResyncReason, ResyncRequestMsg, RowPushMsg, RowPushRefusal, RowPushRejectMsg,
};

use super::state::SyncClient;

/// Most refusals held for the next tick. The queue drains every tick, so
/// the cap is reached only when refusals arrive faster than one tick sends
/// them. A refusal past the cap is logged and not sent.
pub(super) const ROW_PUSH_REJECT_CAP: usize = 1024;

/// The pseudo-collections Origin sends admin notices of. Origin answers a
/// refusal that names one with the family's full current set.
pub(crate) const DEFINITION_FAMILIES: [&str; 3] =
    ["_alert_rules", "_retention_policies", "_schedules"];

impl SyncClient {
    /// Queue the refusal of `msg`, which failed to apply with `error`.
    pub async fn queue_row_push_reject(&self, msg: &RowPushMsg, error: &NodeDbError) {
        self.queue_reject(row_push_reject(msg, error)).await;
    }

    /// Queue the refusal of an undecodable `RowPush` whose leading fields
    /// name a definition family.
    ///
    /// The refusal names the family and the document ID, when that reads.
    /// Its sequence and peer ID are `0`: they are past the field that does
    /// not decode. Origin answers it with the family's full current set.
    /// Returns the family, or `None` when the body names no family. `None`
    /// queues nothing.
    pub(crate) async fn refuse_undecodable_definition_push(
        &self,
        body: &[u8],
        detail: &str,
    ) -> Option<&'static str> {
        let (family, document_id) = pushed_definition(body)?;
        self.queue_reject(RowPushRejectMsg {
            collection: family.to_string(),
            document_id,
            sequence: 0,
            peer_id: 0,
            refusal: RowPushRefusal::Malformed {
                detail: detail.to_string(),
            },
        })
        .await;
        Some(family)
    }

    /// Queue `reject` for the next push tick.
    async fn queue_reject(&self, reject: RowPushRejectMsg) {
        let mut queue = self.pending_row_push_rejects.lock().await;
        if queue.len() >= ROW_PUSH_REJECT_CAP {
            tracing::error!(
                collection = %reject.collection,
                document_id = %reject.document_id,
                sequence = reject.sequence,
                cap = ROW_PUSH_REJECT_CAP,
                "RowPushReject queue full; Origin is not told about this refused row"
            );
            return;
        }
        queue.push(reject);
    }

    /// Take every queued refusal.
    pub async fn drain_row_push_rejects(&self) -> Vec<RowPushRejectMsg> {
        std::mem::take(&mut *self.pending_row_push_rejects.lock().await)
    }

    /// Put back `unsent`, drained refusals a failed send did not deliver,
    /// ahead of any queued since. Refusals past the cap are logged and
    /// not sent.
    pub async fn requeue_row_push_rejects(&self, unsent: Vec<RowPushRejectMsg>) {
        let mut queue = self.pending_row_push_rejects.lock().await;
        let newer = std::mem::replace(&mut *queue, unsent);
        queue.extend(newer);
        if queue.len() > ROW_PUSH_REJECT_CAP {
            for dropped in queue.drain(ROW_PUSH_REJECT_CAP..) {
                tracing::error!(
                    collection = %dropped.collection,
                    document_id = %dropped.document_id,
                    sequence = dropped.sequence,
                    cap = ROW_PUSH_REJECT_CAP,
                    "RowPushReject queue full; Origin is not told about this refused row"
                );
            }
        }
    }

    /// Owe Origin a resync of every held document shape, after a `RowPush`
    /// whose body did not decode and names no definition family.
    ///
    /// Origin pushes a user row only to a session whose shapes hold its
    /// collection. A document shape's snapshot holds each of its rows as it
    /// stands, so the snapshots bring the skipped row back. A shape that
    /// holds a resync asks for no second one. Returns the shapes owed a
    /// resync, sorted. No shape holds a definition family, so an admin
    /// notice is recovered by the family resync of the next admin connect.
    pub(crate) async fn request_row_push_resync(&self) -> Vec<String> {
        let mut requests: Vec<ResyncRequestMsg> = {
            let shapes = self.shapes.lock().await;
            shapes
                .active_definitions()
                .into_iter()
                .filter_map(|shape| match &shape.shape_type {
                    ShapeType::Document { collection, .. } => Some(ResyncRequestMsg {
                        reason: ResyncReason::CorruptedState,
                        from_mutation_id: 0,
                        collection: collection.clone(),
                        shape_id: shape.shape_id.clone(),
                    }),
                    _ => None,
                })
                .collect()
        };
        requests.sort_by(|a, b| a.shape_id.cmp(&b.shape_id));
        let mut resyncs = self.resyncs.lock().await;
        requests
            .into_iter()
            .filter_map(|request| {
                let shape_id = request.shape_id.clone();
                resyncs.request(request).then_some(shape_id)
            })
            .collect()
    }
}

/// The definition family and document ID a `RowPush` body names, read from
/// its leading fields. `None` when the body names no family.
fn pushed_definition(body: &[u8]) -> Option<(&'static str, String)> {
    let (_, collection_at) = array_header(body, 0)?;
    let collection = read_str(body, collection_at)?;
    let family = DEFINITION_FAMILIES
        .into_iter()
        .find(|family| *family == collection)?;
    let document_id = skip_value(body, collection_at)
        .and_then(|document_at| read_str(body, document_at))
        .unwrap_or_default()
        .to_owned();
    Some((family, document_id))
}

/// The refusal of `msg`. A payload that does not decode is `Malformed`.
/// Any other error is `ApplyFailed`.
fn row_push_reject(msg: &RowPushMsg, error: &NodeDbError) -> RowPushRejectMsg {
    let detail = error.to_string();
    let refusal = if matches!(error.details(), ErrorDetails::Serialization { .. }) {
        RowPushRefusal::Malformed { detail }
    } else {
        RowPushRefusal::ApplyFailed { detail }
    };
    RowPushRejectMsg {
        collection: msg.collection.clone(),
        document_id: msg.document_id.clone(),
        sequence: msg.sequence,
        peer_id: msg.peer_id,
        refusal,
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::wire::RowOp;

    use super::*;
    use crate::sync::client::SyncConfig;

    fn row_push() -> RowPushMsg {
        RowPushMsg {
            collection: "cfg".into(),
            document_id: "k1".into(),
            payload: vec![0xc0],
            op: RowOp::Upsert,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            lsn: 9,
            peer_id: 4,
            sequence: 12,
        }
    }

    #[tokio::test]
    async fn a_decode_error_is_queued_as_malformed() {
        let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
        let error = NodeDbError::serialization("msgpack", "not a row map");
        client.queue_row_push_reject(&row_push(), &error).await;

        let drained = client.drain_row_push_rejects().await;
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].collection, "cfg");
        assert_eq!(drained[0].document_id, "k1");
        assert_eq!(drained[0].sequence, 12);
        assert_eq!(drained[0].peer_id, 4);
        assert!(matches!(
            drained[0].refusal,
            RowPushRefusal::Malformed { .. }
        ));
        assert!(client.drain_row_push_rejects().await.is_empty());
    }

    #[tokio::test]
    async fn a_storage_error_is_queued_as_apply_failed() {
        let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
        let error = NodeDbError::storage("disk full");
        client.queue_row_push_reject(&row_push(), &error).await;
        let drained = client.drain_row_push_rejects().await;
        assert!(matches!(
            drained[0].refusal,
            RowPushRefusal::ApplyFailed { .. }
        ));
    }

    #[tokio::test]
    async fn an_undecodable_row_push_resyncs_every_held_document_shape() {
        use nodedb_types::sync::shape::ShapeDefinition;

        let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
        let shape = |id: &str, shape_type: ShapeType| ShapeDefinition {
            shape_id: id.into(),
            tenant_id: 1,
            shape_type,
            description: String::new(),
            field_filter: vec![],
        };
        {
            let mut shapes = client.shapes().lock().await;
            for id in ["orders_b", "orders_a"] {
                shapes.subscribe(shape(
                    id,
                    ShapeType::Document {
                        collection: "orders".into(),
                        predicate: Vec::new(),
                    },
                ));
            }
            shapes.subscribe(shape(
                "vecs",
                ShapeType::Vector {
                    collection: "vecs".into(),
                    field_name: None,
                },
            ));
        }
        // A gap already holds a resync of one shape.
        assert!(client.check_sequence_gap("orders_b", 1).await.is_none());
        assert!(client.check_sequence_gap("orders_b", 9).await.is_some());

        assert_eq!(
            client.request_row_push_resync().await,
            vec!["orders_a".to_string()]
        );
        let due = client.due_resyncs(0).await;
        let shapes: Vec<&str> = due.iter().map(|r| r.shape_id.as_str()).collect();
        assert_eq!(shapes, vec!["orders_a", "orders_b"]);
        let full = due.iter().find(|r| r.shape_id == "orders_a");
        assert!(full.is_some_and(|r| r.collection == "orders" && r.from_mutation_id == 0));
    }

    /// A `RowPush` body of `collection` cut short inside its trailing
    /// integers, so it does not decode.
    fn truncated_push(collection: &str) -> Vec<u8> {
        let mut msg = row_push();
        msg.collection = collection.into();
        msg.document_id = "1:nightly".into();
        let mut body = zerompk::to_msgpack_vec(&msg).expect("encode row push");
        body.truncate(body.len() - 6);
        assert!(zerompk::from_msgpack::<RowPushMsg>(&body).is_err());
        body
    }

    #[tokio::test]
    async fn an_undecodable_admin_notice_refuses_its_family() {
        let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
        for family in DEFINITION_FAMILIES {
            assert_eq!(
                client
                    .refuse_undecodable_definition_push(&truncated_push(family), "truncated")
                    .await,
                Some(family)
            );
            let drained = client.drain_row_push_rejects().await;
            assert_eq!(drained.len(), 1);
            assert_eq!(drained[0].collection, family);
            assert_eq!(drained[0].document_id, "1:nightly");
            assert!(matches!(
                drained[0].refusal,
                RowPushRefusal::Malformed { .. }
            ));
        }
    }

    #[tokio::test]
    async fn an_undecodable_user_row_push_refuses_nothing() {
        let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
        assert_eq!(
            client
                .refuse_undecodable_definition_push(&truncated_push("orders"), "truncated")
                .await,
            None
        );
        assert_eq!(
            client
                .refuse_undecodable_definition_push(&[0xc1], "not msgpack")
                .await,
            None
        );
        assert!(client.drain_row_push_rejects().await.is_empty());
    }

    #[tokio::test]
    async fn requeued_refusals_go_ahead_of_newer_ones() {
        let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
        let error = NodeDbError::storage("disk full");
        let mut first = row_push();
        first.sequence = 1;
        client.queue_row_push_reject(&first, &error).await;
        let unsent = client.drain_row_push_rejects().await;

        let mut second = row_push();
        second.sequence = 2;
        client.queue_row_push_reject(&second, &error).await;
        client.requeue_row_push_rejects(unsent).await;

        let order: Vec<u64> = client
            .drain_row_push_rejects()
            .await
            .iter()
            .map(|r| r.sequence)
            .collect();
        assert_eq!(order, vec![1, 2]);
    }
}
