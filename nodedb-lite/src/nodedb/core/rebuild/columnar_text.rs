// SPDX-License-Identifier: Apache-2.0

//! Legacy automatic columnar text and system geohash recovery.

use crate::engine::fts::manager::TextStamp;
use crate::engine::index_integration::GeohashRow;
use crate::{error::LiteError, nodedb::core::types::NodeDbLite, storage::engine::StorageEngine};

impl<S: StorageEngine> NodeDbLite<S> {
    pub(super) async fn rebuild_columnar_text(&self) -> Result<(), LiteError> {
        let crs = self.query_engine.crs_context();
        for collection in self.columnar.collection_names()? {
            let Some(schema) = self.columnar.schema(&collection)? else {
                continue;
            };
            let profile = self.columnar.profile(&collection)?;
            for values in self.columnar.list_rows(&collection).await? {
                let row_id = self.columnar.storage_id_for_row(&collection, &values)?;
                crate::engine::index_integration::index_row_text(
                    &collection,
                    &row_id,
                    &schema.columns,
                    &values,
                    &self.fts_state.manager,
                    TextStamp::UNVERSIONED,
                )?;
                crate::engine::index_integration::index_geohash(
                    GeohashRow {
                        collection: &collection,
                        row_id: &row_id,
                        schema: &schema,
                        profile: profile.as_ref(),
                        values: &values,
                    },
                    &self.fts_state.manager,
                    &crs,
                    TextStamp::UNVERSIONED,
                )?;
            }
            self.fts_state
                .commits
                .snapshots
                .bump_structural(&collection);
        }
        Ok(())
    }
}
