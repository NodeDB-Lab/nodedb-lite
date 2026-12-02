// SPDX-License-Identifier: Apache-2.0

//! Checked frontier encoding and bounded startup reads.

use std::collections::HashMap;

use nodedb_types::Namespace;

use crate::{error::LiteError, storage::engine::StorageEngine};

const PREFIX: &[u8] = b"sync.stream_seq:";
const END: &[u8] = b"sync.stream_seq;";
const PAGE_SIZE: usize = 256;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Frontier {
    pub(super) last_assigned: u64,
    pub(super) last_acked: u64,
}

pub(super) fn key(stream_id: u64) -> Vec<u8> {
    format!("sync.stream_seq:{stream_id:016x}").into_bytes()
}

pub(super) fn encode(frontier: Frontier) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&frontier.last_assigned.to_be_bytes());
    bytes.extend_from_slice(&frontier.last_acked.to_be_bytes());
    bytes
}

pub(super) fn decode(key: &[u8], value: &[u8]) -> Result<(u64, Frontier), LiteError> {
    let invalid = || LiteError::Corrupted {
        detail: format!(
            "invalid stream frontier {key:02X?}: restore a valid backup before reopening"
        ),
    };
    let id = key.strip_prefix(PREFIX).ok_or_else(invalid)?;
    if id.len() != 16
        || !id
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return Err(invalid());
    }
    let id = std::str::from_utf8(id).map_err(|_| invalid())?;
    let stream_id = u64::from_str_radix(id, 16).map_err(|_| invalid())?;
    let (assigned, acked) = value.split_at_checked(8).ok_or_else(invalid)?;
    let assigned: [u8; 8] = assigned.try_into().map_err(|_| invalid())?;
    let acked: [u8; 8] = acked.try_into().map_err(|_| invalid())?;
    let frontier = Frontier {
        last_assigned: u64::from_be_bytes(assigned),
        last_acked: u64::from_be_bytes(acked),
    };
    if frontier.last_acked > frontier.last_assigned {
        return Err(invalid());
    }
    Ok((stream_id, frontier))
}

pub(super) async fn load<S: StorageEngine>(
    storage: &S,
) -> Result<HashMap<u64, Frontier>, LiteError> {
    let mut state = HashMap::new();
    let mut cursor = PREFIX.to_vec();
    loop {
        let page = storage
            .scan_range_bounded(Namespace::Meta, Some(&cursor), Some(END), Some(PAGE_SIZE))
            .await?;
        if page.is_empty() {
            break;
        }
        let mut previous: Option<&[u8]> = None;
        for (raw_key, value) in &page {
            if raw_key.as_slice() < cursor.as_slice()
                || raw_key.as_slice() >= END
                || previous.is_some_and(|previous| previous >= raw_key.as_slice())
            {
                return Err(LiteError::Corrupted {
                    detail: "stream frontier scan is out of order: restore a valid backup before reopening".into(),
                });
            }
            let (stream_id, frontier) = decode(raw_key, value)?;
            if state.insert(stream_id, frontier).is_some() {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "duplicate stream frontier {stream_id:016x}: restore a valid backup before reopening"
                    ),
                });
            }
            previous = Some(raw_key);
        }
        if let Some((last, _)) = page.last() {
            cursor.clone_from(last);
            cursor.push(0);
        }
    }
    Ok(state)
}
