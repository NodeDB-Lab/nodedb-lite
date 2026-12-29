// SPDX-License-Identifier: Apache-2.0

//! Spatial recovery from durable source rows and applied CRDT fields.

use nodedb_types::geometry::SridGeometry;

use crate::{
    error::LiteError,
    nodedb::{core::types::NodeDbLite, lock_ext::LockExt},
    storage::engine::StorageEngine,
};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Rebuild every spatial index from the durable spatial source rows,
    /// then from CRDT state (cold start fallback).
    ///
    /// Every live entry of a committed spatial write has a source row. Each
    /// row indexes at the ordinal of the write that stored it. The rebuild
    /// keeps no ended entry, so a read at a cut before the reopen finds only
    /// the entries that are live at the reopen.
    ///
    /// The CRDT pass scans all collections for geometry-valued fields. A
    /// field holds a geometry in any stored form: native, a GeoJSON string,
    /// or a GeoJSON object. A field a source row already indexed for the
    /// document keeps that entry.
    ///
    /// A document write never runs the index SRID check, so a stored value
    /// can name an undefined SRID or a second SRID in one field. No index
    /// ever held such a value. The rebuild skips it and logs the document.
    ///
    /// A source row that does not decode or index fails the rebuild. A row
    /// that does not read as a document fails the rebuild.
    pub(crate) async fn rebuild_spatial_indices(&self) -> Result<(), LiteError> {
        #[cfg(feature = "sql")]
        let crs = self.query_engine.crs_context();
        #[cfg(not(feature = "sql"))]
        let crs = nodedb_crs::CrsContext::builtin_only();
        let rows = crate::engine::spatial::source::read_all(self.storage.as_ref()).await?;
        let crdt = self.crdt.lock_or_recover();
        let collections = crdt.collection_names();
        let mut rebuilt = std::collections::HashSet::new();
        let mut spatial = self.spatial.lock_or_recover();
        let prior_keys: std::collections::HashSet<(String, String)> =
            spatial.tree_keys().into_iter().collect();
        spatial.clear_all();
        for row in &rows {
            spatial.index_document(
                &row.collection,
                &row.field,
                &row.doc_id,
                &row.geometry,
                &crs,
                row.ordinal,
            )?;
            if !rebuilt.contains(row.collection.as_str()) {
                rebuilt.insert(row.collection.clone());
            }
        }

        for collection in &collections {
            if crate::nodedb::collection::is_reserved_collection(collection) {
                continue;
            }
            let ids = crdt.list_ids(collection);
            let mut collection_rebuilt = false;
            for id in &ids {
                let Some(loro_val) = crdt.read(collection, id) else {
                    continue;
                };
                let doc = crate::nodedb::convert::loro_value_to_document(id, &loro_val)?;
                for (field, value) in &doc.fields {
                    if spatial.has_document(collection, field, id) {
                        continue;
                    }
                    let indexed = SridGeometry::from_value(value, &crs)
                        .map_err(LiteError::from)
                        .and_then(|geom| match geom {
                            Some(g) => {
                                spatial.index_document_unversioned(collection, field, id, &g, &crs)
                            }
                            None => Ok(()),
                        });
                    match indexed {
                        Ok(()) => {
                            collection_rebuilt = true;
                        }
                        Err(e) => {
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
            if collection_rebuilt && !rebuilt.contains(collection.as_str()) {
                rebuilt.insert(collection.clone());
            }
        }
        spatial.finish_open_rebuild(prior_keys);
        drop(spatial);
        for collection in rebuilt {
            self.fts_state
                .commits
                .snapshots
                .bump_structural(&collection);
        }
        Ok(())
    }
}
