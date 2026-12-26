// SPDX-License-Identifier: Apache-2.0

//! Cross-kind synchronous admission allocates IDs and capacity together.

use super::{
    FtsOutbound, PendingFtsDelete, PendingFtsIndex, PendingFtsOperation,
    recovery::advance,
    state::{Admission, index},
};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};

pub(super) const STAGING_CAP: usize = 4096;

impl Admission {
    pub(super) fn allocate(
        &mut self,
        mut op: PendingFtsOperation,
    ) -> Result<PendingFtsOperation, LiteError> {
        let batch = self.next_batch;
        let next_batch = advance(batch)?;
        let kind = index(op.namespace())?;
        let key = if kind == 0 {
            self.next_insert
        } else {
            self.next_delete
        };
        let next_key = advance(key)?;
        match &mut op {
            PendingFtsOperation::Index { key: out, entry } => {
                *out = key.to_be_bytes().to_vec();
                entry.batch_id = batch;
            }
            PendingFtsOperation::Delete { key: out, entry } => {
                *out = key.to_be_bytes().to_vec();
                entry.batch_id = batch;
            }
        }
        self.next_batch = next_batch;
        if kind == 0 {
            self.next_insert = next_key;
        } else {
            self.next_delete = next_key;
        }
        Ok(op)
    }
}
impl<S: StorageEngine> FtsOutbound<S> {
    pub fn stage_index(
        &self,
        collection: &str,
        doc_id: &str,
        fields: Vec<(String, String)>,
    ) -> Result<(), LiteError> {
        self.stage(PendingFtsOperation::Index {
            key: Vec::new(),
            entry: PendingFtsIndex {
                batch_id: 0,
                collection: collection.into(),
                doc_id: doc_id.into(),
                fields,
                seq: 0,
            },
        })
    }
    pub fn stage_delete(&self, collection: &str, doc_id: &str) -> Result<(), LiteError> {
        self.stage(PendingFtsOperation::Delete {
            key: Vec::new(),
            entry: PendingFtsDelete {
                batch_id: 0,
                collection: collection.into(),
                doc_id: doc_id.into(),
                seq: 0,
            },
        })
    }
    fn stage(&self, op: PendingFtsOperation) -> Result<(), LiteError> {
        let mut state = self.shared.state.lock_or_recover();
        state.check()?;
        let mut extra = [0, 0];
        extra[index(op.namespace())?] = 1;
        state.room(extra)?;
        let op = state.allocate(op)?;
        state.volatile[index(op.namespace())?] += 1;
        state.staged.push_back(op);
        self.shared.sync_full(&state);
        Ok(())
    }
}
