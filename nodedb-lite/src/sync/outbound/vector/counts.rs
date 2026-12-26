// SPDX-License-Identifier: Apache-2.0

//! Cached capacity counts refresh only after an uncertain retirement.

use nodedb_types::Namespace;

use super::{VectorOutbound, state::Admission, types::invalid};
use crate::{error::LiteError, storage::engine::StorageEngine};

const PAGE_SIZE: usize = 256;

pub(super) struct QueueCount {
    pub value: u64,
    pub dirty: bool,
}

impl QueueCount {
    pub fn recovered(value: u64) -> Self {
        Self {
            value,
            dirty: false,
        }
    }
}

impl Admission {
    pub(super) fn count_mut(&mut self, namespace: Namespace) -> Result<&mut QueueCount, LiteError> {
        match namespace {
            Namespace::VectorInsertPending => Ok(&mut self.insert_count),
            Namespace::VectorDeletePending => Ok(&mut self.delete_count),
            _ => Err(invalid("count names an unexpected pending namespace")),
        }
    }
}

impl<S: StorageEngine> VectorOutbound<S> {
    pub(super) async fn current_count(
        &self,
        admission: &mut Admission,
        namespace: Namespace,
    ) -> Result<u64, LiteError> {
        let count = admission.count_mut(namespace)?;
        if !count.dirty {
            return Ok(count.value);
        }
        let mut value = 0u64;
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let keys = self
                .storage
                .scan_keys_range(namespace, cursor.as_deref(), None, PAGE_SIZE)
                .await?;
            if keys.is_empty() {
                break;
            }
            let mut previous = cursor.as_deref();
            for key in &keys {
                if key.len() != 8
                    || key.as_slice() == [0; 8]
                    || previous.is_some_and(|previous| key.as_slice() < previous)
                {
                    return Err(invalid(
                        "pending count scan has an invalid or unordered key",
                    ));
                }
                if previous.is_some_and(|previous| key.as_slice() == previous) {
                    return Err(invalid("pending count scan repeats a key"));
                }
                value = value
                    .checked_add(1)
                    .ok_or_else(|| invalid("pending count exceeds u64"))?;
                previous = Some(key);
            }
            if let Some(last) = keys.last() {
                let mut after = last.clone();
                after.push(0);
                cursor = Some(after);
            }
        }
        *count = QueueCount::recovered(value);
        admission.sync_full();
        Ok(value)
    }

    pub async fn pending_insert_count(&self) -> Result<u64, LiteError> {
        self.pending_count(Namespace::VectorInsertPending).await
    }

    pub async fn pending_delete_count(&self) -> Result<u64, LiteError> {
        self.pending_count(Namespace::VectorDeletePending).await
    }

    async fn pending_count(&self, namespace: Namespace) -> Result<u64, LiteError> {
        let mut admission = self.enter_admission().await?;
        admission.check()?;
        self.current_count(&mut admission, namespace).await
    }
}
