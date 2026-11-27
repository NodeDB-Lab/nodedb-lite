// SPDX-License-Identifier: Apache-2.0

//! Spatial cold recovery from applied CRDT fields.

use nodedb_types::geometry::SridGeometry;

use crate::{
    error::LiteError,
    nodedb::{core::types::NodeDbLite, lock_ext::LockExt},
    storage::engine::StorageEngine,
};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Rebuild spatial indices from CRDT state (cold start fallback).
    ///
    /// Scans all collections for geometry-valued fields and indexes them.
    /// Called when checkpoint restore produces empty spatial indices.
    ///
    /// A field holds a geometry in any stored form: native, a GeoJSON
    /// string, or a GeoJSON object.
    ///
    /// A document write never runs the index SRID check, so a stored value
    /// can name an undefined SRID or a second SRID in one field. No index
    /// ever held such a value. The rebuild skips it and logs the document.
    ///
    /// A row that does not read as a document fails the rebuild.
    pub(crate) fn rebuild_spatial_indices(&self) -> Result<(), LiteError> {
        let crs = self.query_engine.crs_context();
        let crdt = self.crdt.lock_or_recover();
        let collections = crdt.collection_names();
        let mut spatial = self.spatial.lock_or_recover();

        for collection in &collections {
            if crate::nodedb::collection::is_reserved_collection(collection) {
                continue;
            }
            let ids = crdt.list_ids(collection);
            for id in &ids {
                let Some(loro_val) = crdt.read(collection, id) else {
                    continue;
                };
                let doc = crate::nodedb::convert::loro_value_to_document(id, &loro_val)?;
                for (field, value) in &doc.fields {
                    let indexed = SridGeometry::from_value(value, &crs)
                        .map_err(LiteError::from)
                        .and_then(|geom| match geom {
                            Some(g) => {
                                spatial.index_document_unversioned(collection, field, id, &g, &crs)
                            }
                            None => Ok(()),
                        });
                    if let Err(e) = indexed {
                        tracing::warn!(
                            collection = %collection,
                            field = %field,
                            doc_id = %id,
                            error = %e,
                            "spatial rebuild: stored geometry not indexable"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
