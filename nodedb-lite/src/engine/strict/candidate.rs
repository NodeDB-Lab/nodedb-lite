// SPDX-License-Identifier: Apache-2.0

//! Reads of a strict collection through a transaction block's candidate.

use std::collections::BTreeMap;

use nodedb_types::{Namespace, Value};

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::crud::decode_tuple;
use super::key_validation::checked_row;
use super::prepared::StrictCandidate;

impl StrictCandidate {
    /// The current rows of the collection with the candidate's writes merged
    /// over the stored rows, in storage key order, as a published scan lists them.
    ///
    /// Own inserts appear, own updates replace, and own deletes vanish.
    pub(crate) async fn current_rows<S: StorageEngine>(
        &self,
        storage: &S,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let prefix = super::key::collection_prefix(&self.collection);
        let mut rows: BTreeMap<Vec<u8>, Vec<Value>> = BTreeMap::new();
        for (key, bytes) in storage.scan_prefix(Namespace::Strict, &prefix).await? {
            if self.pending.contains_key(&key) {
                continue;
            }
            let values = checked_row(&self.state, &self.collection, &key, &bytes)?;
            rows.insert(key, values);
        }
        for (key, tuple) in &self.pending {
            if let Some(tuple) = tuple {
                rows.insert(key.clone(), decode_tuple(&self.state, tuple)?);
            }
        }
        Ok(rows.into_values().collect())
    }
}
