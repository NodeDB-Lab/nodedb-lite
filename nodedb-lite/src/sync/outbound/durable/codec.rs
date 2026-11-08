//! Pending payload identity checks shared by queue operations.

use super::state::DurableEntry;
use crate::error::LiteError;
use nodedb_types::Namespace;

pub(crate) trait PendingPayload: Clone + Send + 'static {
    fn batch_id(&self) -> u64;
    fn collection(&self) -> &str;
    fn seq(&self) -> u64;
    fn set_seq(&mut self, seq: u64);
    fn encode(&self) -> Result<Vec<u8>, LiteError>;
    fn decode(payload: &[u8]) -> Result<Self, LiteError>;
}

pub(crate) fn encode_payload<T: zerompk::ToMessagePack>(value: &T) -> Result<Vec<u8>, LiteError> {
    zerompk::to_msgpack_vec(value).map_err(|error| LiteError::Serialization {
        detail: format!("outbound payload encode: {error}"),
    })
}
pub(crate) fn decode_payload<T: zerompk::FromMessagePackOwned>(
    payload: &[u8],
) -> Result<T, LiteError> {
    zerompk::from_msgpack(payload).map_err(|error| LiteError::Corrupted {
        detail: format!("outbound payload decode: {error}: restore a valid backup"),
    })
}
pub(super) fn invalid(detail: impl Into<String>) -> LiteError {
    LiteError::Corrupted {
        detail: format!("{}: restore a valid backup", detail.into()),
    }
}
pub(super) fn checked<T: PendingPayload>(
    key: Vec<u8>,
    payload: Vec<u8>,
) -> Result<DurableEntry, LiteError> {
    let id = key_id(&key)?;
    let decoded = T::decode(&payload)?;
    if decoded.batch_id() != id || decoded.collection().is_empty() {
        return Err(invalid(format!(
            "outbound key {id} contradicts payload identity"
        )));
    }
    Ok(DurableEntry {
        key,
        batch_id: id,
        collection: decoded.collection().into(),
        seq: decoded.seq(),
        payload,
    })
}
pub(super) fn key_id(key: &[u8]) -> Result<u64, LiteError> {
    let bytes: [u8; 8] = key
        .try_into()
        .map_err(|_| invalid("outbound key requires eight bytes"))?;
    let id = u64::from_be_bytes(bytes);
    if id == 0 {
        return Err(invalid("outbound key cannot be zero"));
    }
    Ok(id)
}
pub(super) fn check(
    namespace: Namespace,
    key: Vec<u8>,
    payload: Vec<u8>,
) -> Result<DurableEntry, LiteError> {
    match namespace {
        Namespace::ColumnarPending => {
            checked::<crate::sync::outbound::columnar::PendingColumnarBatch>(key, payload)
        }
        Namespace::TimeseriesPending => {
            checked::<crate::sync::outbound::timeseries::PendingTimeseriesBatch>(key, payload)
        }
        Namespace::KvPushPending => {
            checked::<crate::sync::outbound::kv::PendingKvWrite>(key, payload)
        }
        Namespace::SpatialInsertPending => {
            checked::<crate::sync::outbound::spatial::PendingSpatialInsert>(key, payload)
        }
        Namespace::SpatialDeletePending => {
            checked::<crate::sync::outbound::spatial::PendingSpatialDelete>(key, payload)
        }
        _ => Err(invalid("unsupported durable outbound namespace")),
    }
}
pub(super) fn engine_kind(
    namespace: Namespace,
) -> Result<nodedb_types::sync::wire::EngineKind, LiteError> {
    use nodedb_types::sync::wire::EngineKind;
    match namespace {
        Namespace::ColumnarPending => Ok(EngineKind::Columnar),
        Namespace::TimeseriesPending => Ok(EngineKind::Timeseries),
        Namespace::KvPushPending => Ok(EngineKind::Kv),
        Namespace::SpatialInsertPending | Namespace::SpatialDeletePending => {
            Ok(EngineKind::Spatial)
        }
        _ => Err(invalid("unsupported durable outbound namespace")),
    }
}
pub(super) fn high_water_key(namespace: Namespace) -> Result<Vec<u8>, LiteError> {
    let name = match namespace {
        Namespace::ColumnarPending => "columnar",
        Namespace::TimeseriesPending => "timeseries",
        Namespace::KvPushPending => "kv",
        Namespace::SpatialInsertPending => "spatial_insert",
        Namespace::SpatialDeletePending => "spatial_delete",
        _ => return Err(invalid("unsupported durable outbound namespace")),
    };
    Ok(format!("outbound_{name}_high_water").into_bytes())
}
