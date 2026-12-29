// SPDX-License-Identifier: Apache-2.0

//! Read operations for strict document collections.

use nodedb_strict::arrow_extract::extract_column_to_arrow;
use nodedb_types::Namespace;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::crud::decode_tuple;
use super::engine::{StrictEngine, strict_err_to_lite};

impl<S: StorageEngine> StrictEngine<S> {
    /// Point lookup by PK. Returns the row as a Vec<Value>, or None.
    pub async fn get(&self, collection: &str, pk: &Value) -> Result<Option<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;

        match self.storage.get(Namespace::Strict, &key).await? {
            Some(bytes) => {
                super::key_validation::checked_row(&state, collection, &key, &bytes).map(Some)
            }
            None => Ok(None),
        }
    }

    /// Point lookup with column projection. Only decodes the requested columns.
    pub async fn get_projected(
        &self,
        collection: &str,
        pk: &Value,
        columns: &[&str],
    ) -> Result<Option<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;

        match self.storage.get(Namespace::Strict, &key).await? {
            Some(bytes) => {
                super::key_validation::checked_row(&state, collection, &key, &bytes)?;
                let mut values = Vec::with_capacity(columns.len());
                for col_name in columns {
                    let val = state
                        .decoder
                        .extract_by_name(&bytes, col_name)
                        .map_err(strict_err_to_lite)?;
                    values.push(val);
                }
                Ok(Some(values))
            }
            None => Ok(None),
        }
    }

    /// Scan all rows in a collection. Returns raw tuple bytes for Arrow extraction.
    pub async fn scan_raw(&self, collection: &str) -> Result<Vec<Vec<u8>>, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = super::key::collection_prefix(collection);
        let entries = self.storage.scan_prefix(Namespace::Strict, &prefix).await?;
        entries
            .into_iter()
            .map(|(key, value)| {
                super::key_validation::checked_row(&state, collection, &key, &value)?;
                Ok(value)
            })
            .collect()
    }

    /// Scan all rows and extract a single column into an Arrow array.
    #[cfg(feature = "columnar")]
    pub async fn scan_column_to_arrow(
        &self,
        collection: &str,
        col_idx: usize,
    ) -> Result<arrow::array::ArrayRef, LiteError> {
        let state = self.get_state(collection)?;
        let tuples = self.scan_raw(collection).await?;
        let refs: Vec<&[u8]> = tuples.iter().map(|t| t.as_slice()).collect();

        extract_column_to_arrow(&state.schema, &state.decoder, &refs, col_idx)
            .map_err(strict_err_to_lite)
    }

    /// Scan all rows and extract multiple columns into Arrow arrays.
    #[cfg(feature = "columnar")]
    pub async fn scan_columns_to_arrow(
        &self,
        collection: &str,
        col_indices: &[usize],
    ) -> Result<Vec<arrow::array::ArrayRef>, LiteError> {
        let state = self.get_state(collection)?;
        let tuples = self.scan_raw(collection).await?;
        let refs: Vec<&[u8]> = tuples.iter().map(|t| t.as_slice()).collect();

        let mut arrays = Vec::with_capacity(col_indices.len());
        for &idx in col_indices {
            let arr = extract_column_to_arrow(&state.schema, &state.decoder, &refs, idx)
                .map_err(strict_err_to_lite)?;
            arrays.push(arr);
        }
        Ok(arrays)
    }

    /// Scan all rows in a collection and decode each to `Vec<Value>`.
    ///
    /// Returns rows in storage key order. Column order matches the schema
    /// definition order, consistent with `schema().columns`.
    pub async fn list_rows(&self, collection: &str) -> Result<Vec<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let raw_tuples = self.scan_raw(collection).await?;
        let mut rows = Vec::with_capacity(raw_tuples.len());
        for bytes in &raw_tuples {
            rows.push(decode_tuple(&state, bytes)?);
        }
        Ok(rows)
    }

    /// Count the number of rows in a collection.
    pub async fn count(&self, collection: &str) -> Result<usize, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = super::key::collection_prefix(collection);
        let entries = self.storage.scan_prefix(Namespace::Strict, &prefix).await?;
        for (key, value) in &entries {
            super::key_validation::checked_row(&state, collection, key, value)?;
        }
        Ok(entries.len())
    }
}
