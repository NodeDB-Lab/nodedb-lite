//! HTAP brige: CDC from strict document collections to columnar materialized views.
//!
//! When a materialized view is created, every INSERT/UPDATE/DELETE on the source
//! strict collection is replicated to the target columnar collection. In Lite,
//! this happens synchronously at the API level (no background WAL reader needed,
//! since the KV store handles durability).
//!
//! The bridge tracks:
//! - Source → target collection mapping
//! - Last replicated timestamp (for lag measurement)
//! - Row count delta (for consistency checks)
//!
//! All methods take `&self`; the view map lives behind a `Mutex` that is
//! held only briefly and never across `.await`. The bridge is therefore
//! natively `Send + Sync` and is stored as `Arc<HtapBridge>` (no outer
//! `Mutex<HtapBridge>` needed).

use std::collections::HashMap;
use std::sync::Mutex;

use nodedb_types::value::Value;

#[cfg(all(feature = "sql", feature = "columnar"))]
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
#[cfg(all(feature = "sql", feature = "columnar"))]
use crate::query::LiteQueryEngine;
#[cfg(all(feature = "sql", feature = "columnar"))]
use crate::query::columnar_ops::writes::{delete_rows, insert_row};
#[cfg(all(feature = "sql", feature = "columnar"))]
use crate::query::document_ops::purge::purge_columnar_derived;
use crate::storage::engine::StorageEngine;

/// Metadata for a single materialized view.
#[derive(Debug, Clone)]
pub struct MaterializedView {
    /// Source strict collection name.
    pub source: String,
    /// Target columnar collection name.
    pub target: String,
    /// Timestamp of the last replicated change (millis since epoch).
    pub last_replicated_ms: u64,
    /// Number of rows replicated.
    pub rows_replicated: u64,
}

/// Manages CDC bridges between strict document collections and columnar
/// materialized views.
pub struct HtapBridge {
    /// Source collection name → list of materialized views.
    views: Mutex<HashMap<String, Vec<MaterializedView>>>,
}

impl HtapBridge {
    /// Create an empty bridge with no materialized views.
    pub fn new() -> Self {
        Self {
            views: Mutex::new(HashMap::new()),
        }
    }

    fn lock_views(&self) -> std::sync::MutexGuard<'_, HashMap<String, Vec<MaterializedView>>> {
        match self.views.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Register a new materialized view.
    pub fn register_view(&self, source: &str, target: &str) {
        let view = MaterializedView {
            source: source.to_string(),
            target: target.to_string(),
            last_replicated_ms: crate::runtime::now_millis(),
            rows_replicated: 0,
        };
        self.lock_views()
            .entry(source.to_string())
            .or_default()
            .push(view);
    }

    /// Remove a materialized view by target name.
    pub fn remove_view(&self, target: &str) {
        let mut g = self.lock_views();
        for views in g.values_mut() {
            views.retain(|v| v.target != target);
        }
        g.retain(|_, views| !views.is_empty());
    }

    /// Get all materialized views for a source collection (returns clones).
    pub fn views_for_source(&self, source: &str) -> Vec<MaterializedView> {
        self.lock_views().get(source).cloned().unwrap_or_default()
    }

    /// Get a materialized view by target name (returns clone).
    pub fn view_by_target(&self, target: &str) -> Option<MaterializedView> {
        self.lock_views()
            .values()
            .flatten()
            .find(|v| v.target == target)
            .cloned()
    }

    /// List all materialized view target names.
    pub fn all_targets(&self) -> Vec<String> {
        self.lock_views()
            .values()
            .flatten()
            .map(|v| v.target.clone())
            .collect()
    }

    /// Replicate an INSERT from a source strict collection to all its
    /// materialized columnar views, one commit per view under `permit`. Each
    /// view's row stamps an ordinal drawn right before its own commit, as do
    /// the deletes below, so no commit publishes another view's ordinal.
    ///
    /// Each view row commits with its R-tree entries and vector nodes.
    #[cfg(all(feature = "sql", feature = "columnar"))]
    pub(crate) async fn replicate_insert<S: StorageEngine>(
        &self,
        permit: &TextMutationPermit,
        source: &str,
        values: &[Value],
        engine: &LiteQueryEngine<S>,
    ) -> Result<(), LiteError> {
        let targets = self.views_for_source(source);
        for target in targets {
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            insert_row(engine, permit, &target.target, values.to_vec(), stamp).await?;
            let mut views = self.lock_views();
            if let Some(view) = views
                .get_mut(source)
                .and_then(|views| views.iter_mut().find(|view| view.target == target.target))
            {
                view.rows_replicated = view.rows_replicated.saturating_add(1);
                view.last_replicated_ms = crate::runtime::now_millis();
            }
        }
        Ok(())
    }

    /// Replicate a DELETE to each materialized view and return storage errors.
    ///
    /// Each view row's R-tree entries and vector nodes leave in the batch
    /// that ends the row.
    #[cfg(all(feature = "sql", feature = "columnar"))]
    pub(crate) async fn replicate_delete<S: StorageEngine>(
        &self,
        permit: &TextMutationPermit,
        source: &str,
        pk: &Value,
        engine: &LiteQueryEngine<S>,
    ) -> Result<(), LiteError> {
        let targets = self.views_for_source(source);
        for target in targets {
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            let removed = delete_rows(
                engine,
                permit,
                &target.target,
                std::slice::from_ref(pk),
                stamp,
            )
            .await?;
            if removed > 0 {
                let mut views = self.lock_views();
                if let Some(view) = views
                    .get_mut(source)
                    .and_then(|views| views.iter_mut().find(|view| view.target == target.target))
                {
                    view.last_replicated_ms = crate::runtime::now_millis();
                }
            }
        }
        Ok(())
    }

    /// Erase key `pk` from each materialized view of `source`: the current
    /// row and every stored version of it. Returns the view rows erased.
    ///
    /// The current row's R-tree entries and vector nodes leave in the batch
    /// that ends it. A later batch removes every entry the row derived, its
    /// ended history included.
    #[cfg(all(feature = "sql", feature = "columnar"))]
    pub(crate) async fn erase<S: StorageEngine>(
        &self,
        permit: &TextMutationPermit,
        source: &str,
        pk: &Value,
        engine: &LiteQueryEngine<S>,
    ) -> Result<u64, LiteError> {
        let columnar = engine.columnar_engine();
        let targets = self.views_for_source(source);
        let mut erased = 0u64;
        for target in targets {
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            delete_rows(
                engine,
                permit,
                &target.target,
                std::slice::from_ref(pk),
                stamp,
            )
            .await?;
            let view_erased = columnar.erase_key(&target.target, pk, permit).await?;
            // The row's derived entries keep their ended history until the
            // purge removes it with the row's versions.
            let row_id = columnar.storage_id_for_key(&target.target, std::slice::from_ref(pk))?;
            purge_columnar_derived(engine, permit, &target.target, &row_id).await?;
            erased = erased.saturating_add(view_erased);
        }
        Ok(erased)
    }

    /// Get the replication lag in milliseconds for a materialized view.
    pub fn lag_ms(&self, target: &str) -> u64 {
        self.view_by_target(target)
            .map(|v| crate::runtime::now_millis().saturating_sub(v.last_replicated_ms))
            .unwrap_or(0)
    }

    /// Whether any materialized views exist.
    pub fn is_empty(&self) -> bool {
        self.lock_views().is_empty()
    }
}

impl Default for HtapBridge {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use super::*;

    #[test]
    fn register_and_lookup_view() {
        let bridge = HtapBridge::new();
        bridge.register_view("customers", "customer_analytics");

        assert!(!bridge.is_empty());
        assert_eq!(bridge.views_for_source("customers").len(), 1);
        assert_eq!(
            bridge.views_for_source("customers")[0].target,
            "customer_analytics"
        );
        assert!(bridge.view_by_target("customer_analytics").is_some());
        assert!(bridge.view_by_target("nonexistent").is_none());
    }

    #[test]
    fn remove_view() {
        let bridge = HtapBridge::new();
        bridge.register_view("customers", "analytics_1");
        bridge.register_view("customers", "analytics_2");

        assert_eq!(bridge.views_for_source("customers").len(), 2);

        bridge.remove_view("analytics_1");
        assert_eq!(bridge.views_for_source("customers").len(), 1);
        assert_eq!(
            bridge.views_for_source("customers")[0].target,
            "analytics_2"
        );
    }

    #[test]
    fn multiple_sources() {
        let bridge = HtapBridge::new();
        bridge.register_view("orders", "order_analytics");
        bridge.register_view("customers", "customer_analytics");

        assert_eq!(bridge.all_targets().len(), 2);
    }

    #[tokio::test]
    async fn replication_propagates_source_storage_errors() {
        let engine = crate::query::engine::test_engine().await;
        let permit = engine.fts_state.admit_exclusive().await.expect("admit");
        let bridge = HtapBridge::new();
        bridge.register_view("source", "missing_target");
        assert!(
            bridge
                .replicate_insert(&permit, "source", &[Value::Integer(1)], &engine)
                .await
                .is_err()
        );
        assert_eq!(
            bridge
                .view_by_target("missing_target")
                .expect("view")
                .rows_replicated,
            0
        );
        assert!(
            bridge
                .replicate_delete(&permit, "source", &Value::Integer(1), &engine)
                .await
                .is_err()
        );
    }
}
