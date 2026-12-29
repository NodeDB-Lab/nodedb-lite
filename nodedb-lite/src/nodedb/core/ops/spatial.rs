// SPDX-License-Identifier: Apache-2.0

//! Spatial index public API: insert, delete, bbox search, nearest-neighbor.

use nodedb_types::error::NodeDbResult;

use crate::engine::spatial::prepared::SpatialStep;
use crate::nodedb::core::types::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    // ── Spatial public API ────────────────────────────────────────────────────

    /// Index a geometry in a collection's spatial index.
    ///
    /// `field` identifies which geometry field is being indexed (allows a
    /// collection to carry multiple spatial fields).  If the document was
    /// previously indexed under the same `(collection, field, doc_id)`, the
    /// old entry is replaced (upsert semantics).
    ///
    /// Fails with a data exception when the field's index holds another
    /// SRID, or when no CRS defines the geometry's SRID. A refused insert
    /// writes nothing and changes no index.
    ///
    /// The insert waits for write admission and commits its source row and
    /// its sync entry in one batch. The index takes the entry once the batch
    /// commits, stamped with an ordinal drawn under the admission.
    pub async fn spatial_insert(
        &self,
        collection: &str,
        field: &str,
        doc_id: &str,
        geometry: &nodedb_types::geometry::SridGeometry,
    ) -> NodeDbResult<()> {
        crate::nodedb::collection::check_user_collection(collection)?;
        self.require_writable("spatial_insert")?;
        let step = SpatialStep::put(collection, field, doc_id, geometry.clone());
        self.write_spatial_steps(vec![step]).await
    }

    /// Remove a document's geometry from the spatial index. A read-only
    /// database refuses the delete.
    ///
    /// The delete waits for write admission and commits the removal of its
    /// source row and its sync entry in one batch. The index ends the entry
    /// once the batch commits, at an ordinal drawn under the admission.
    pub async fn spatial_delete(
        &self,
        collection: &str,
        field: &str,
        doc_id: &str,
    ) -> NodeDbResult<()> {
        crate::nodedb::collection::check_user_collection(collection)?;
        self.require_writable("spatial_delete")?;
        let step = SpatialStep::remove(collection, field, doc_id);
        self.write_spatial_steps(vec![step]).await
    }

    /// Commit `steps` as one spatial write under a new write admission.
    async fn write_spatial_steps(&self, steps: Vec<SpatialStep>) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            let guard = self.fts_state.admit_mutation().await?;
            let result = crate::query::spatial_ops::writes::write_spatial(
                &self.query_engine,
                guard.permit(),
                steps,
            )
            .await;
            guard.finish(result).map_err(Into::into)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = steps;
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Bounding-box range search: returns all doc entry IDs whose bbox
    /// intersects the query rectangle.
    pub fn spatial_search_bbox(
        &self,
        collection: &str,
        field: &str,
        query: &nodedb_types::BoundingBox,
    ) -> Vec<nodedb_spatial::rtree::RTreeEntry> {
        let scoped = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &scoped
            && pin.check_collection(collection).is_err()
        {
            return Vec::new();
        }
        let spatial = self.spatial.lock_or_recover();
        match scoped {
            Some(pin) => spatial.search_entries_at(collection, field, query, pin.cut().ordinal),
            None => spatial
                .search(collection, field, query)
                .into_iter()
                .cloned()
                .collect(),
        }
    }

    /// Nearest-neighbor search: returns the `k` closest spatial entries to
    /// the given `(lng, lat)` point.
    pub fn spatial_nearest(
        &self,
        collection: &str,
        field: &str,
        lng: f64,
        lat: f64,
        k: usize,
    ) -> Vec<nodedb_spatial::rtree::NnResult> {
        let scoped = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &scoped
            && pin.check_collection(collection).is_err()
        {
            return Vec::new();
        }
        let spatial = self.spatial.lock_or_recover();
        match scoped {
            Some(pin) => spatial.nearest_at(collection, field, lng, lat, k, pin.cut().ordinal),
            None => spatial.nearest(collection, field, lng, lat, k),
        }
    }
}
