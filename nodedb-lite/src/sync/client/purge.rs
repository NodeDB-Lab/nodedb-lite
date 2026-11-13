//! Purge catch-up state of the sync client: the server watermark, the
//! collections the replica holds, and what a purge or a database resync
//! makes the client forget.

use std::collections::BTreeSet;

use nodedb_types::hlc::Hlc;

use super::state::SyncClient;

impl SyncClient {
    /// The `server_watermark` the next handshake names.
    pub async fn server_watermark(&self) -> u64 {
        *self.server_watermark.lock().await
    }

    /// Set the `server_watermark` the next handshake names.
    pub(crate) async fn set_server_watermark(&self, watermark: u64) {
        *self.server_watermark.lock().await = watermark;
    }

    /// The collections this replica holds Origin state of: each collection
    /// Origin reported an incarnation for, and each collection a shape
    /// subscribes.
    pub(crate) async fn held_collections(&self) -> BTreeSet<String> {
        let mut held: BTreeSet<String> = self.incarnations.lock().await.keys().cloned().collect();
        let shapes = self.shapes.lock().await;
        held.extend(
            shapes
                .active_definitions()
                .into_iter()
                .filter_map(|definition| definition.collection().map(str::to_string)),
        );
        held
    }

    /// Whether a purge of `collection` at `incarnation` removes what the
    /// replica holds. A later incarnation held here is a newer collection of
    /// the same name, which the purge does not touch.
    pub(crate) async fn purge_applies(&self, collection: &str, incarnation: Hlc) -> bool {
        self.incarnations
            .lock()
            .await
            .get(collection)
            .is_none_or(|held| *held <= incarnation)
    }

    /// Forget everything this client tracks for a purged `collection`: its
    /// incarnation, its announce, its faults, and every shape on it.
    pub(crate) async fn evict_collection(&self, collection: &str) {
        self.forget_collection_tracking(collection).await;
        let shape_ids: Vec<String> = {
            let mut shapes = self.shapes.lock().await;
            let ids: Vec<String> = shapes
                .active_definitions()
                .into_iter()
                .filter(|definition| definition.collection() == Some(collection))
                .map(|definition| definition.shape_id.clone())
                .collect();
            for id in &ids {
                shapes.unsubscribe(id);
            }
            ids
        };
        let mut last_seen = self.last_seen_lsn.lock().await;
        for id in &shape_ids {
            last_seen.remove(id);
        }
    }

    /// Forget the incarnation, announce and faults of `collection`. Its
    /// shapes stay.
    pub(crate) async fn forget_collection_tracking(&self, collection: &str) {
        self.incarnations.lock().await.remove(collection);
        self.announces.lock().await.forget(collection);
        self.faults.lock().await.clear_collection(collection);
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};

    use super::*;
    use crate::sync::client::SyncConfig;

    fn client() -> SyncClient {
        SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"))
    }

    fn shape(id: &str, collection: &str) -> ShapeDefinition {
        ShapeDefinition {
            shape_id: id.into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: collection.into(),
                predicate: Vec::new(),
            },
            description: String::new(),
            field_filter: vec![],
        }
    }

    #[tokio::test]
    async fn a_purge_of_an_earlier_incarnation_spares_a_later_one() {
        let client = client();
        client.adopt_incarnation("orders", Hlc::new(20, 0)).await;
        assert!(!client.purge_applies("orders", Hlc::new(10, 0)).await);
        assert!(client.purge_applies("orders", Hlc::new(20, 0)).await);
        assert!(client.purge_applies("orders", Hlc::new(30, 0)).await);
        assert!(client.purge_applies("unknown", Hlc::new(1, 0)).await);
    }

    #[tokio::test]
    async fn eviction_drops_the_collection_shapes_and_incarnation_only() {
        let client = client();
        client.adopt_incarnation("orders", Hlc::new(20, 0)).await;
        {
            let mut shapes = client.shapes().lock().await;
            shapes.subscribe(shape("o", "orders"));
            shapes.subscribe(shape("u", "users"));
        }
        assert_eq!(
            client.held_collections().await,
            BTreeSet::from(["orders".to_string(), "users".to_string()])
        );
        client.evict_collection("orders").await;
        client.evict_collection("orders").await;
        assert_eq!(client.collection_incarnation("orders").await, None);
        let shapes = client.shapes().lock().await;
        assert!(!shapes.is_subscribed("o"));
        assert!(shapes.is_subscribed("u"));
    }
}
