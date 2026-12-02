// SPDX-License-Identifier: Apache-2.0

//! Resolve exact atomic-write outcomes before publishing frontier state.

use nodedb_types::Namespace;

use super::{codec::Frontier, tracker::StreamState};
use crate::{
    error::LiteError,
    storage::engine::{StorageEngine, WriteOp},
};

pub(super) struct Change {
    pub(super) namespace: Namespace,
    pub(super) key: Vec<u8>,
    pub(super) prior: Option<Vec<u8>>,
    pub(super) next: Option<Vec<u8>>,
}

pub(super) async fn persist<S: StorageEngine>(
    storage: &S,
    stream_id: u64,
    state: &mut StreamState,
    next: Frontier,
    changes: &[Change],
) -> Result<(), LiteError> {
    let ops: Vec<_> = changes
        .iter()
        .map(|change| match &change.next {
            Some(value) => WriteOp::Put {
                ns: change.namespace,
                key: change.key.clone(),
                value: value.clone(),
            },
            None => WriteOp::Delete {
                ns: change.namespace,
                key: change.key.clone(),
            },
        })
        .collect();
    // An interrupted backend call can commit without returning its outcome.
    // Keep this fence unless the complete expected or prior state is proven.
    state.fence = Some(format!(
        "stream {stream_id:016x} durable operation is unresolved. Close and reopen the database before sending"
    ));
    if let Err(error) = storage.batch_write(&ops).await {
        let mut matches_prior = true;
        let mut matches_next = true;
        for change in changes {
            match storage.get(change.namespace, &change.key).await {
                Ok(actual) => {
                    matches_prior &= actual == change.prior;
                    matches_next &= actual == change.next;
                }
                Err(read_error) => {
                    return Err(fence(state, stream_id, &error, &read_error.to_string()));
                }
            }
        }
        if !matches_next {
            if matches_prior {
                state.fence = None;
                return Err(error);
            }
            return Err(fence(
                state,
                stream_id,
                &error,
                "stored records match neither complete outcome",
            ));
        }
    }
    state.frontier = Some(next);
    state.fence = None;
    Ok(())
}

fn fence(state: &mut StreamState, stream_id: u64, error: &LiteError, outcome: &str) -> LiteError {
    let detail = format!(
        "stream {stream_id:016x} durable outcome is unresolved after {error}: {outcome}. Close and reopen the database before sending"
    );
    state.fence = Some(detail.clone());
    LiteError::Storage { detail }
}
