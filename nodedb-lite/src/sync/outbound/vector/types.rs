// SPDX-License-Identifier: Apache-2.0

//! Vector outbound payloads and their shared operation view.

use crate::error::LiteError;
use nodedb_types::Namespace;
use zerompk::{FromMessagePack, Read, SliceReader};

/// A single pending vector insert awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingVectorInsert {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Document ID.
    pub id: String,
    /// Raw embedding values.
    pub vector: Vec<f32>,
    /// Embedding dimension.
    pub dim: usize,
    /// Named vector field; empty string = default (no named field).
    pub field_name: String,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    #[serde(default)]
    pub seq: u64,
}

/// A single pending vector delete awaiting sync to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingVectorDelete {
    /// Monotonic batch ID for ACK correlation.
    pub batch_id: u64,
    /// Collection name.
    pub collection: String,
    /// Document ID.
    pub id: String,
    /// Named vector field; empty string = default (no named field).
    pub field_name: String,
    /// Stable idempotent-producer seq for this entry. 0 = not yet assigned;
    /// assigned at first drain and persisted so re-sends after reconnect reuse
    /// the same seq (Origin dedups instead of double-applying).
    #[serde(default)]
    pub seq: u64,
}

/// A durable vector operation in shared insert/delete order.
#[derive(Debug, Clone)]
pub enum PendingVectorOperation {
    Insert {
        key: Vec<u8>,
        entry: PendingVectorInsert,
    },
    Delete {
        key: Vec<u8>,
        entry: PendingVectorDelete,
    },
}

impl PendingVectorOperation {
    pub fn batch_id(&self) -> u64 {
        match self {
            Self::Insert { entry, .. } => entry.batch_id,
            Self::Delete { entry, .. } => entry.batch_id,
        }
    }

    pub fn collection(&self) -> &str {
        match self {
            Self::Insert { entry, .. } => &entry.collection,
            Self::Delete { entry, .. } => &entry.collection,
        }
    }

    pub fn seq(&self) -> u64 {
        match self {
            Self::Insert { entry, .. } => entry.seq,
            Self::Delete { entry, .. } => entry.seq,
        }
    }

    pub fn durable_key(&self) -> &[u8] {
        match self {
            Self::Insert { key, .. } | Self::Delete { key, .. } => key,
        }
    }

    pub fn namespace(&self) -> Namespace {
        match self {
            Self::Insert { .. } => Namespace::VectorInsertPending,
            Self::Delete { .. } => Namespace::VectorDeletePending,
        }
    }

    pub fn set_seq(&mut self, seq: u64) {
        match self {
            Self::Insert { entry, .. } => entry.seq = seq,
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
            Self::Insert { entry, .. } => zerompk::to_msgpack_vec(entry),
            Self::Delete { entry, .. } => zerompk::to_msgpack_vec(entry),
        }
        .map_err(|error| LiteError::Serialization {
            detail: format!("vector outbound encode: {error}"),
        })
    }

    pub(super) fn decode(
        namespace: Namespace,
        key: Vec<u8>,
        payload: &[u8],
    ) -> Result<Self, LiteError> {
        let operation = match namespace {
            Namespace::VectorInsertPending => decode_payload(payload).map(|entry| Self::Insert { key, entry }),
            Namespace::VectorDeletePending => decode_payload(payload).map(|entry| Self::Delete { key, entry }),
            _ => return Err(invalid("unexpected pending namespace")),
        }.map_err(|error| LiteError::Serialization { detail: format!("vector outbound decode in {namespace:?}: {error}; inspect pending records before reopening") })?;
        if operation.batch_id() == 0 {
            return Err(invalid("zero batch ID"));
        }
        Ok(operation)
    }
}

pub(super) fn invalid(detail: &str) -> LiteError {
    LiteError::Corrupted {
        detail: format!(
            "vector outbound {detail}; inspect pending records or restore a valid backup before reopening"
        ),
    }
}

fn decode_payload<T: for<'de> FromMessagePack<'de>>(bytes: &[u8]) -> Result<T, LiteError> {
    let mut reader = SliceReader::new(bytes);
    let value = T::read(&mut reader).map_err(|error| LiteError::Serialization {
        detail: format!("vector outbound decode: {error}"),
    })?;
    if !matches!(reader.peek_marker(), Err(zerompk::Error::BufferTooSmall)) {
        return Err(invalid("payload has trailing bytes"));
    }
    Ok(value)
}
