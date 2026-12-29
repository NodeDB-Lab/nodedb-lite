// SPDX-License-Identifier: Apache-2.0

//! Post-construction index and overlay rebuilds run at the end of `open_restored`.

use std::collections::BTreeSet;

use super::restore::ReplayedRows;

use nodedb_types::error::NodeDbResult;

use crate::nodedb::core::types::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::access::StoreAccess;
use crate::storage::engine::StorageEngine;

pub(super) struct PostOpenFlags {
    pub sparse_checkpoint_present: bool,
    pub fts_checkpoint_complete: bool,
    pub spatial_checkpoint_present: bool,
    pub csr_restored: bool,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Load secondary indexes and rebuild any derived overlays whose stored
    /// checkpoints are absent, incomplete, or superseded.
    pub(super) async fn run_post_open_rebuilds(
        &self,
        replayed_rows: &ReplayedRows,
        flags: PostOpenFlags,
        access: StoreAccess,
    ) -> NodeDbResult<()> {
        // Remove index entries of the pre-catalog layout, load the secondary
        // indexes, then rebuild those whose stored entries may not match their
        // rows (see `index::legacy` and `index::rebuild`).
        {
            let mut known: BTreeSet<String> = self
                .crdt
                .lock_or_recover()
                .collection_names()
                .into_iter()
                .collect();
            known.extend(self.strict.collection_names());
            #[cfg(feature = "columnar")]
            known.extend(self.columnar.collection_names()?);
            let persisted_metas =
                crate::nodedb::collection::ddl::load_persisted_collection_metas(&*self.storage)
                    .await?;
            #[cfg(feature = "sql")]
            for (name, meta) in &persisted_metas {
                self.query_engine
                    .set_schema_version(name, meta.descriptor_version);
            }
            known.extend(persisted_metas.into_keys());
            // Nothing reads the old entries, so a read-only open keeps them.
            if access.persists() {
                crate::index::legacy::clear_legacy_entries(&*self.storage, &known).await?;
            }
            #[cfg(feature = "sql")]
            {
                let indexes = &self.query_engine.indexes;
                let loaded = indexes.load(&*self.storage, access).await?;
                crate::index::rebuild::rebuild_at_open(
                    indexes,
                    &*self.storage,
                    &self.fts_state.commits,
                    &self.crdt,
                    &self.strict,
                    loaded.rebuild_all,
                    access,
                )
                .await?;
            }
        }

        // Ordinary CRDT postings can reuse compatible checkpoints. Durable strict
        // and valid-time sources replace their postings on every open.
        #[cfg(feature = "fts")]
        {
            let fts_empty = self.fts_state.manager.lock_or_recover().is_empty();
            if fts_empty || !flags.fts_checkpoint_complete {
                self.rebuild_text_indices().await?;
            }
            if !flags.sparse_checkpoint_present {
                self.rebuild_sparse_checkpoint(access).await?;
            }
            self.rebuild_authoritative_text_indices().await?;
            for (collection, rows) in replayed_rows {
                if self.strict.schema(collection).is_some()
                    || crate::engine::document::history::ops::is_bitemporal(
                        self.storage.as_ref(),
                        collection,
                    )
                    .await?
                {
                    continue;
                }
                // The replay runs at open, before any reader exists.
                let ts = crate::engine::fts::manager::TextStamp::UNVERSIONED;
                self.reindex_documents_local(collection, rows.iter().map(String::as_str), ts)?;
            }
            self.mark_fts_trusted_if_clean();
        }
        #[cfg(not(feature = "fts"))]
        let _ = (replayed_rows, &flags);

        // Rebuild every R-tree when no checkpoint exists, or when the stored
        // checkpoint is behind the committed spatial source rows: a crash or
        // a fence after a spatial commit leaves it so.
        #[cfg(feature = "spatial")]
        {
            let spatial_complete =
                crate::engine::spatial::trust::is_complete(self.storage.as_ref()).await?;
            let spatial_current = flags.spatial_checkpoint_present && spatial_complete;
            if !spatial_current {
                self.rebuild_spatial_indices().await?;
            } else if !spatial_complete {
                self.spatial.lock_or_recover().set_needs_complete(true);
            }
        }

        // Rewrite any edges left over from the legacy pre-EdgeId batch-insert
        // key format to the EdgeId-keyed form, once. Guarded by a Meta
        // marker; a no-op scan after the first successful run. Failing this
        // fails the open, the same way the other restore steps above do.
        #[cfg(feature = "graph")]
        self.migrate_legacy_edge_keys(access).await?;

        // Rebuild CSR graph indices when no checkpoint exists, when one the
        // catalog names did not restore, or when the stored checkpoints are
        // behind the committed edge rows: a crash or a fence after an edge
        // commit leaves them so. Pass 1 reads CRDT edge documents. Pass 2
        // reads Namespace::GraphHistory for bitemporal collections. The
        // rebuild installs the node labels from their source rows.
        // The guard is a statement temporary, so it is released before the
        // rebuild awaits. `db` is not shared yet, so the check cannot go
        // stale before the rebuild runs.
        #[cfg(feature = "graph")]
        {
            let csr_empty = self.csr.lock_or_recover().is_empty();
            let csr_complete =
                crate::engine::graph::checkpoint::is_complete(self.storage.as_ref()).await?;
            let csr_current = flags.csr_restored && csr_complete;
            if csr_empty || !csr_current {
                self.rebuild_graph_indices().await?;
            } else if !csr_complete {
                self.csr_state.lock_or_recover().set_needs_complete(true);
            }
        }
        Ok(())
    }
}
