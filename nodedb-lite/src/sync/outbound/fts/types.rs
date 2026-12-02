// SPDX-License-Identifier: Apache-2.0

//! Durable FTS outbound payloads: per-field index entries and deletes.

/// A single pending FTS index operation awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingFtsIndex {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Document ID.
    pub doc_id: String,
    /// One `(field, text)` pair per indexed top-level string field, sorted by
    /// field name. Field names are never empty. Origin builds the
    /// whole-document index and one index per field from these pairs.
    pub fields: Vec<(String, String)>,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    #[serde(default)]
    pub seq: u64,
}

/// A single pending FTS delete operation awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingFtsDelete {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Document ID.
    pub doc_id: String,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    #[serde(default)]
    pub seq: u64,
}

use crate::error::LiteError;
use nodedb_types::Namespace;
use zerompk::{FromMessagePack, Read, SliceReader};

/// A durable FTS operation in shared insert/delete order.
#[derive(Debug, Clone)]
pub enum PendingFtsOperation {
    Index {
        key: Vec<u8>,
        entry: PendingFtsIndex,
    },
    Delete {
        key: Vec<u8>,
        entry: PendingFtsDelete,
    },
}

impl PendingFtsOperation {
    pub fn batch_id(&self) -> u64 {
        match self {
            Self::Index { entry, .. } => entry.batch_id,
            Self::Delete { entry, .. } => entry.batch_id,
        }
    }

    pub fn collection(&self) -> &str {
        match self {
            Self::Index { entry, .. } => &entry.collection,
            Self::Delete { entry, .. } => &entry.collection,
        }
    }

    pub fn seq(&self) -> u64 {
        match self {
            Self::Index { entry, .. } => entry.seq,
            Self::Delete { entry, .. } => entry.seq,
        }
    }

    pub fn durable_key(&self) -> &[u8] {
        match self {
            Self::Index { key, .. } | Self::Delete { key, .. } => key,
        }
    }

    pub fn namespace(&self) -> Namespace {
        match self {
            Self::Index { .. } => Namespace::FtsIndexPending,
            Self::Delete { .. } => Namespace::FtsDeletePending,
        }
    }

    pub fn set_seq(&mut self, seq: u64) {
        match self {
            Self::Index { entry, .. } => entry.seq = seq,
            Self::Delete { entry, .. } => entry.seq = seq,
        }
    }

    pub fn encode_with_seq(&self, seq: u64) -> Result<Vec<u8>, LiteError> {
        if self.seq() == seq {
            return self.encode();
        }
        let mut stamped = self.clone();
        stamped.set_seq(seq);
        stamped.encode()
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, LiteError> {
        match self {
            Self::Index { entry, .. } => zerompk::to_msgpack_vec(entry),
            Self::Delete { entry, .. } => zerompk::to_msgpack_vec(entry),
        }
        .map_err(|error| LiteError::Serialization {
            detail: format!("FTS outbound encode: {error}"),
        })
    }

    pub(super) fn decode(
        namespace: Namespace,
        key: Vec<u8>,
        payload: &[u8],
    ) -> Result<Self, LiteError> {
        let operation = match namespace {
            Namespace::FtsIndexPending => decode_payload(payload).map(|entry| Self::Index { key, entry }),
            Namespace::FtsDeletePending => decode_payload(payload).map(|entry| Self::Delete { key, entry }),
            _ => return Err(invalid("unexpected pending namespace")),
        }.map_err(|error| LiteError::Serialization { detail: format!("FTS outbound decode in {namespace:?}: {error}; inspect pending records before reopening") })?;
        if operation.batch_id() == 0 {
            return Err(invalid("zero batch ID"));
        }
        Ok(operation)
    }
}

pub(super) fn invalid(detail: &str) -> LiteError {
    LiteError::Corrupted {
        detail: format!(
            "FTS outbound {detail}; inspect pending records or restore a valid backup before reopening"
        ),
    }
}

fn decode_payload<T: for<'de> FromMessagePack<'de>>(bytes: &[u8]) -> Result<T, LiteError> {
    let mut reader = SliceReader::new(bytes);
    let value = T::read(&mut reader).map_err(|error| LiteError::Serialization {
        detail: format!("FTS outbound decode: {error}"),
    })?;
    if !matches!(reader.peek_marker(), Err(zerompk::Error::BufferTooSmall)) {
        return Err(invalid("payload has trailing bytes"));
    }
    Ok(value)
}
