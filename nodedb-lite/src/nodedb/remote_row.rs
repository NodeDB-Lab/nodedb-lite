// SPDX-License-Identifier: Apache-2.0

//! One row change Origin sends to this replica.
//!
//! A row body holds no valid interval, so an upsert names the stored
//! interval of the Origin version it reflects. A delete is a tombstone and
//! carries none.

use nodedb_types::sync::wire::{RowOp, RowPushMsg};

/// One row change from Origin, as this replica applies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteRow<'a> {
    /// The row's MessagePack post-image, valid over
    /// `[valid_from_ms, valid_until_ms)`. `[i64::MIN, i64::MAX)` is all
    /// time.
    Upsert {
        payload: &'a [u8],
        valid_from_ms: i64,
        valid_until_ms: i64,
    },
    /// The row's removal.
    Delete,
}

impl<'a> RemoteRow<'a> {
    /// The change a `RowPush` frame names.
    pub fn of_push(msg: &'a RowPushMsg) -> Self {
        match msg.op {
            RowOp::Upsert => Self::Upsert {
                payload: &msg.payload,
                valid_from_ms: msg.valid_from_ms,
                valid_until_ms: msg.valid_until_ms,
            },
            RowOp::Delete => Self::Delete,
        }
    }

    /// An upsert of `payload` valid for all time.
    pub fn all_time(payload: &'a [u8]) -> Self {
        Self::Upsert {
            payload,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
        }
    }
}
