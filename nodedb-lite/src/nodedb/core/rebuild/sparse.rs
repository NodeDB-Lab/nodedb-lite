// SPDX-License-Identifier: Apache-2.0

//! Sparse cold recovery remains independent of search field declarations.

use crate::engine::{
    document::history::ops::current_document_page,
    fts::rebuild::{PAGE_BYTES, PAGE_RECORDS},
};
use crate::{
    error::LiteError,
    nodedb::{convert::loro_value_to_document, core::types::NodeDbLite, lock_ext::LockExt},
    storage::{access::StoreAccess, engine::StorageEngine},
};
use nodedb_types::error::NodeDbResult;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Persist every rebuilt sparse index before partial source checkpoints can run.
    ///
    /// The public source rows apply over the rebuilt documents when the
    /// stored checkpoint state is not complete. A read-only `access`
    /// rebuilds in memory and writes no checkpoint.
    pub(crate) async fn rebuild_sparse_checkpoint(&self, access: StoreAccess) -> NodeDbResult<()> {
        let _permit = self.fts_state.admit_exclusive().await?;
        let mut rebuilt = self.rebuild_sparse_documents().await?;
        if !crate::engine::sparse_vector::trust::is_complete(self.storage.as_ref()).await? {
            let rows =
                crate::engine::sparse_vector::source::read_all(self.storage.as_ref()).await?;
            for row in &rows {
                let collection = row.key.collection();
                if !rebuilt.contains(collection) {
                    rebuilt.insert(collection.to_owned());
                }
            }
            self.sparse_state
                .manager
                .lock_or_recover()
                .apply_sources(rows);
        }
        for collection in &rebuilt {
            self.fts_state.commits.snapshots.bump_structural(collection);
        }
        if !access.persists() {
            return Ok(());
        }
        self.write_sparse_checkpoint().await
    }

    /// Store the complete sparse checkpoint.
    ///
    /// While no source commit is fenced, the same batch removes every public
    /// source row and marks the checkpoint complete. A fenced database keeps
    /// its rows and the incomplete state, so its next open applies them. The
    /// caller holds exclusive write admission.
    pub(crate) async fn write_sparse_checkpoint(&self) -> NodeDbResult<()> {
        let retire = self.fts_state.commits.check_available().is_ok();
        let mut trailer = Vec::new();
        if retire {
            trailer =
                crate::engine::sparse_vector::source::all_deletes(self.storage.as_ref()).await?;
            trailer.push(crate::engine::sparse_vector::trust::complete_op()?);
        }
        let checkpoint = {
            let manager = self.sparse_state.manager.lock_or_recover();
            crate::engine::sparse_vector::checkpoint::serialize_sparse(manager.checkpoint_data())?
                .with_trailer(trailer)
        };
        crate::engine::sparse_vector::checkpoint::write_serialized_sparse(
            self.storage.as_ref(),
            checkpoint,
        )
        .await?;
        if retire {
            let mut manager = self.sparse_state.manager.lock_or_recover();
            manager.clear_sources();
            manager.clear_dirty_after_restore();
        }
        Ok(())
    }

    pub(super) async fn rebuild_sparse_documents(
        &self,
    ) -> Result<std::collections::HashSet<String>, LiteError> {
        let mut rebuilt = std::collections::HashSet::new();
        let collections = self.crdt.lock_or_recover().collection_names();
        for collection in collections {
            if crate::nodedb::collection::is_reserved_collection(&collection)
                || self.is_authoritative_text_collection(&collection).await?
            {
                continue;
            }
            rebuilt.insert(collection.clone());
            let mut cursor: Option<String> = None;
            loop {
                let ids = self.crdt.lock_or_recover().live_ids_page(
                    &collection,
                    cursor.as_deref(),
                    PAGE_RECORDS,
                    PAGE_BYTES,
                )?;
                if ids.is_empty() {
                    break;
                }
                for id in ids {
                    let fields = self
                        .crdt
                        .lock_or_recover()
                        .read_document(&collection, &id)
                        .map(|value| loro_value_to_document(&id, &value).map(|doc| doc.fields))
                        .transpose()?;
                    if let Some(fields) = fields {
                        self.sparse_state
                            .manager
                            .lock_or_recover()
                            .index_document_fields(&collection, &id, &fields);
                    }
                    cursor = Some(id);
                }
            }
        }
        for collection in self.list_bitemporal_collections().await? {
            rebuilt.insert(collection.clone());
            let mut cursor: Option<Vec<u8>> = None;
            loop {
                let page = current_document_page(
                    &*self.storage,
                    &collection,
                    cursor.as_deref(),
                    PAGE_RECORDS,
                    PAGE_BYTES,
                )
                .await?;
                let Some(last_key) = page.last_key else {
                    break;
                };
                for (_, id, fields) in page.entries {
                    self.sparse_state
                        .manager
                        .lock_or_recover()
                        .index_document_fields(&collection, &id, &fields);
                }
                cursor = Some(last_key);
            }
        }
        Ok(rebuilt)
    }
}
