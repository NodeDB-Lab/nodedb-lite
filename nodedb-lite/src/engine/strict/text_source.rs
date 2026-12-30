// SPDX-License-Identifier: Apache-2.0

//! Bounded authoritative strict rows for text rebuilds.

use super::{
    crud::decode_tuple,
    engine::{CollectionState, StrictEngine},
};
use crate::{error::LiteError, storage::engine::StorageEngine};
use nodedb_types::{Namespace, Value};

pub(crate) struct StrictTextPage {
    pub entries: Vec<(Vec<u8>, Vec<Value>)>,
}

pub(crate) struct StrictTextVersion {
    pub values: Vec<Value>,
    pub system_from: i64,
    pub system_to: i64,
}

impl StrictTextVersion {
    #[cfg(test)]
    pub(super) fn mutation_ordinal(&self) -> i64 {
        if self.system_to == i64::MAX {
            self.system_from
        } else {
            self.system_to
        }
    }
}

pub(crate) struct StrictTextVersionPage {
    pub versions: Vec<StrictTextVersion>,
    pub last_key: Option<Vec<u8>>,
}

pub(super) fn decode_text_version(
    state: &CollectionState,
    collection: &str,
    bytes: &[u8],
) -> Result<StrictTextVersion, LiteError> {
    let split = bytes
        .len()
        .checked_sub(8)
        .ok_or_else(|| LiteError::Serialization {
            detail: format!("strict history value of '{collection}' omits its interval end"),
        })?;
    let end = bytes[split..]
        .try_into()
        .map_err(|_| LiteError::Serialization {
            detail: format!("strict history value of '{collection}' has an invalid interval end"),
        })?;
    let values = decode_tuple(state, &bytes[..split])?;
    let system_from = super::crud::extract_system_from_values(&values);
    Ok(StrictTextVersion {
        values,
        system_from,
        system_to: i64::from_be_bytes(end),
    })
}

impl<S: StorageEngine> StrictEngine<S> {
    pub(crate) async fn text_versions_page(
        &self,
        collection: &str,
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<StrictTextVersionPage, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = super::key::collection_prefix(collection);
        let page = self
            .storage
            .scan_prefix_from_budgeted(
                Namespace::StrictHistory,
                &prefix,
                after_key,
                max_records,
                max_bytes,
            )
            .await?;
        let last_key = page.entries.last().map(|(key, _)| key.clone());
        let versions = page
            .entries
            .into_iter()
            .map(|(key, bytes)| {
                super::key_validation::checked_history(&state, collection, &key, &bytes)?;
                decode_text_version(&state, collection, &bytes)
            })
            .collect::<Result<_, _>>()?;
        Ok(StrictTextVersionPage { versions, last_key })
    }

    pub(crate) async fn text_rows_page(
        &self,
        collection: &str,
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<StrictTextPage, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = super::key::collection_prefix(collection);
        let page = self
            .storage
            .scan_prefix_from_budgeted(
                Namespace::Strict,
                &prefix,
                after_key,
                max_records,
                max_bytes,
            )
            .await?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for (key, bytes) in page.entries {
            let values = super::key_validation::checked_row(&state, collection, &key, &bytes)?;
            entries.push((key, values));
        }
        Ok(StrictTextPage { entries })
    }
}

#[cfg(all(test, feature = "fts"))]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use std::sync::Arc;

    #[tokio::test]
    async fn strict_text_pages_preserve_primary_key_order_and_current_projection() {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let engine = StrictEngine::new(storage);
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("body", ColumnType::String),
        ])
        .unwrap();
        engine.create_collection("rows", schema).await.unwrap();
        for id in [1, 2] {
            engine
                .insert(
                    crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                    "rows",
                    &[Value::Integer(id), Value::String("alpha".into())],
                )
                .await
                .unwrap();
        }
        let first = engine.text_rows_page("rows", None, 1, 4096).await.unwrap();
        assert_eq!(first.entries[0].1[0], Value::Integer(1));
        let second = engine
            .text_rows_page("rows", Some(&first.entries[0].0), 1, 4096)
            .await
            .unwrap();
        assert_eq!(second.entries[0].1[0], Value::Integer(2));
        assert!(
            engine
                .text_rows_page("rows", Some(&second.entries[0].0), 1, 4096)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
    }
}
