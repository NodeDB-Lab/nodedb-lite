// SPDX-License-Identifier: Apache-2.0

//! Text mutations from committed strict history intervals.

use std::sync::Arc;

use nodedb_types::Namespace;

use super::{engine::StrictEngine, text_source::decode_text_version};
use crate::engine::fts::FtsState;
use crate::engine::fts::manager::TextStamp;
use crate::engine::index_integration::row_text_fields;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::{StorageEngine, WriteOp};

impl<S: StorageEngine> StrictEngine<S> {
    pub(crate) fn set_text_state(&self, text: Arc<FtsState>) {
        let _ = self.text.set(text);
    }

    pub(crate) async fn commit(
        &self,
        collection: &str,
        ops: Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        let mut versions = Vec::new();
        if state.schema.bitemporal && self.text.get().is_some() {
            for op in &ops {
                if let WriteOp::Put {
                    ns: Namespace::StrictHistory,
                    value,
                    ..
                } = op
                {
                    versions.push(decode_text_version(&state, collection, value)?);
                }
            }
        }
        // End prior text before starting replacements at the same ordinal.
        versions.sort_by_key(|v| (v.mutation_ordinal(), v.system_to == i64::MAX));
        if !versions.is_empty() {
            crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        }
        self.commit_indexed(collection, ops).await?;
        if versions.is_empty() {
            return Ok(());
        }
        let Some(text) = self.text.get() else {
            return Ok(());
        };
        // Storage and index-catalog locks leave before taking the text manager.
        // API and SQL callers hold text mutation admission across this commit.
        let mut manager = text.manager.lock_or_recover();
        for version in versions {
            let id = self.storage_id_for_row(collection, &version.values)?;
            if version.system_to == i64::MAX {
                manager.index_document_fields_at(
                    collection,
                    &id,
                    &row_text_fields(&state.schema.columns, &version.values),
                    TextStamp::kept(version.system_from),
                )?;
            } else {
                manager.remove_document_fields_at(
                    collection,
                    &id,
                    TextStamp::kept(version.system_to),
                )?;
            }
        }
        Ok(())
    }
}
