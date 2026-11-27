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
    /// A read-only `access` rebuilds in memory and writes no checkpoint.
    pub(crate) async fn rebuild_sparse_checkpoint(&self, access: StoreAccess) -> NodeDbResult<()> {
        let _permit = self.fts_state.admit_exclusive().await?;
        self.rebuild_sparse_documents().await?;
        if !access.persists() {
            return Ok(());
        }
        let checkpoint = {
            let manager = self.sparse_state.manager.lock_or_recover();
            crate::engine::sparse_vector::checkpoint::serialize_sparse(manager.checkpoint_data())?
        };
        crate::engine::sparse_vector::checkpoint::write_serialized_sparse(
            self.storage.as_ref(),
            checkpoint,
        )
        .await
    }

    pub(super) async fn rebuild_sparse_documents(&self) -> Result<(), LiteError> {
        let collections = self.crdt.lock_or_recover().collection_names();
        for collection in collections {
            if crate::nodedb::collection::is_reserved_collection(&collection)
                || self.is_authoritative_text_collection(&collection).await?
            {
                continue;
            }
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
        Ok(())
    }
}
