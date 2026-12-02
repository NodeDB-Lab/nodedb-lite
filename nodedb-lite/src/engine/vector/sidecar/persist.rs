// SPDX-License-Identifier: Apache-2.0

//! Quantized cache records bind to the exact graph incarnation and generation.

use crate::{
    engine::vector::{VectorIndexKey, VectorState, checkpoint::GraphStamp},
    error::LiteError,
    nodedb::LockExt,
    storage::engine::StorageEngine,
};
use nodedb_types::Namespace;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct StoredSidecar {
    stamp: GraphStamp,
    bytes: Vec<u8>,
}

#[cfg(test)]
pub(super) fn sidecar_storage_key(key: &VectorIndexKey) -> Result<Vec<u8>, LiteError> {
    key.sidecar_key()
}

pub(crate) fn mark_sidecar_current<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) {
    if state.codec_sidecars.lock_or_recover().contains_key(key)
        && let Some(stamp) = state.graph_revisions.lock_or_recover().get(key).cloned()
    {
        state
            .sidecar_revisions
            .lock_or_recover()
            .insert(key.clone(), stamp);
    }
}

/// The sidecar record of `key` for a graph checkpoint at `stamp`.
///
/// `None` when no sidecar is live or the live one encodes another graph generation.
/// Call it with the resident index map locked, so the sidecar matches the checkpointed graph.
pub(crate) fn prepare_current_sidecar_write<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    stamp: &GraphStamp,
) -> Result<Option<crate::storage::engine::WriteOp>, LiteError> {
    if state.sidecar_revisions.lock_or_recover().get(key) != Some(stamp) {
        return Ok(None);
    }
    let sidecars = state.codec_sidecars.lock_or_recover();
    let Some(sidecar) = sidecars.get(key) else {
        return Ok(None);
    };
    prepare_sidecar_write(key, stamp.clone(), sidecar).map(Some)
}

fn prepare_sidecar_write(
    key: &VectorIndexKey,
    stamp: GraphStamp,
    sidecar: &nodedb_vector::rerank::CodecSidecar,
) -> Result<crate::storage::engine::WriteOp, LiteError> {
    let bytes = sidecar
        .to_bytes()
        .map_err(|error| LiteError::Serialization {
            detail: format!("encode vector sidecar for {key}: {error}"),
        })?;
    prepare_sidecar_bytes(key, stamp, bytes)
}

fn prepare_sidecar_bytes(
    key: &VectorIndexKey,
    stamp: GraphStamp,
    bytes: Vec<u8>,
) -> Result<crate::storage::engine::WriteOp, LiteError> {
    let encoded = zerompk::to_msgpack_vec(&StoredSidecar { stamp, bytes }).map_err(|error| {
        LiteError::Serialization {
            detail: format!("encode sidecar envelope for {key}: {error}"),
        }
    })?;
    Ok(crate::storage::engine::WriteOp::Put {
        ns: Namespace::Vector,
        key: key.sidecar_key()?,
        value: crate::storage::checksum::wrap(&encoded),
    })
}

pub(crate) fn validate_envelope(raw: &[u8], envelope: &[u8]) -> Result<(), LiteError> {
    decode_record(raw, envelope).map(|_| ())
}

fn decode_record(raw: &[u8], envelope: &[u8]) -> Result<StoredSidecar, LiteError> {
    let bytes = crate::storage::checksum::unwrap(envelope).ok_or_else(|| {
        crate::engine::vector::durable::validate::invalid_saved(raw, "sidecar checksum mismatch")
    })?;
    let record: StoredSidecar =
        crate::engine::vector::durable::validate::decode_saved(raw, &bytes)?;
    if !crate::engine::vector::durable::valid_token(&record.stamp.incarnation)
        || !crate::engine::vector::durable::valid_token(&record.stamp.generation)
    {
        return Err(crate::engine::vector::durable::validate::invalid_saved(
            raw,
            "invalid sidecar graph generation",
        ));
    }
    Ok(record)
}

pub(crate) async fn try_restore_sidecar<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
) -> Result<bool, LiteError> {
    let Some(expected) = state.graph_revisions.lock_or_recover().get(key).cloned() else {
        return Ok(false);
    };
    if state.sidecar_revisions.lock_or_recover().get(key) == Some(&expected)
        && state.codec_sidecars.lock_or_recover().contains_key(key)
    {
        return Ok(true);
    }
    state.codec_sidecars.lock_or_recover().remove(key);
    state.sidecar_revisions.lock_or_recover().remove(key);
    let raw = key.sidecar_key()?;
    let Some(envelope) = state.storage.get(Namespace::Vector, &raw).await? else {
        return Ok(false);
    };
    let record = decode_record(&raw, &envelope)?;
    if record.stamp != expected {
        return Ok(false);
    }
    let sidecar =
        nodedb_vector::rerank::CodecSidecar::from_bytes(&record.bytes, state.memory.clone())
            .map_err(|error| LiteError::Storage {
                detail: format!("restore sidecar {key}: {error}"),
            })?;
    let _indices = state.hnsw_indices.lock_or_recover();
    if state.graph_revisions.lock_or_recover().get(key) != Some(&expected) {
        return Ok(false);
    }
    state
        .codec_sidecars
        .lock_or_recover()
        .insert(key.clone(), sidecar);
    state
        .sidecar_revisions
        .lock_or_recover()
        .insert(key.clone(), expected);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::vector::{VectorIndexKey, test_support};
    use std::collections::BTreeMap as StdBTreeMap;
    use std::sync::{Arc, Mutex as StdMutex};

    use async_trait::async_trait;
    use nodedb_types::Namespace;
    use nodedb_vector::HnswIndex;
    use nodedb_vector::rerank::CodecName;

    use crate::engine::vector::sidecar::install::install_sidecar_for_index;
    use crate::engine::vector::state::VectorState;
    use crate::error::LiteError;
    use crate::storage::engine::{KvPair, StorageEngine, WriteOp};

    /// A `StorageEngine` backed by an in-memory `BTreeMap` that actually stores
    /// and retrieves bytes. Used for persist/restore tests.
    struct RealMemStore {
        data: StdMutex<StdBTreeMap<Vec<u8>, Vec<u8>>>,
    }

    impl RealMemStore {
        fn new() -> Self {
            Self {
                data: StdMutex::new(StdBTreeMap::new()),
            }
        }

        fn write_raw(&self, key: &[u8], value: Vec<u8>) {
            self.data.lock().unwrap().insert(key.to_vec(), value);
        }
    }

    #[async_trait]
    impl StorageEngine for RealMemStore {
        async fn get(&self, _ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
            Ok(self.data.lock().unwrap().get(key).cloned())
        }

        async fn put(&self, _ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
            self.data
                .lock()
                .unwrap()
                .insert(key.to_vec(), value.to_vec());
            Ok(())
        }

        async fn delete(&self, _ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
            self.data.lock().unwrap().remove(key);
            Ok(())
        }

        async fn scan_prefix_from_budgeted(
            &self,
            _ns: Namespace,
            prefix: &[u8],
            after_key: Option<&[u8]>,
            max_records: usize,
            max_bytes: usize,
        ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
            use crate::storage::engine::{
                PrefixScan, PrefixScanLimit, check_prefix_cursor, prefix_scan_budget_error,
            };

            if max_records == 0 {
                return Ok(PrefixScan::default());
            }
            check_prefix_cursor(prefix, after_key)?;
            let data = self.data.lock().map_err(|_| LiteError::LockPoisoned)?;
            let start = after_key.unwrap_or(prefix).to_vec();
            let mut result = PrefixScan::default();
            let mut bytes = 0usize;
            for (stored_key, value) in data.range(start..) {
                let key = stored_key.as_slice();
                if !key.starts_with(prefix) {
                    break;
                }
                if after_key.is_some_and(|after| key <= after) {
                    continue;
                }
                if result.entries.len() == max_records {
                    result.limit = Some(PrefixScanLimit::Records);
                    break;
                }
                let next_bytes = key
                    .len()
                    .checked_add(value.len())
                    .and_then(|size| bytes.checked_add(size));
                let Some(next_bytes) = next_bytes.filter(|size| *size <= max_bytes) else {
                    if result.entries.is_empty() {
                        return Err(prefix_scan_budget_error(prefix, after_key, max_bytes));
                    }
                    result.limit = Some(PrefixScanLimit::Bytes);
                    break;
                };
                bytes = next_bytes;
                result.entries.push((key.to_vec(), value.clone()));
            }
            Ok(result)
        }

        async fn scan_prefix(
            &self,
            _ns: Namespace,
            _prefix: &[u8],
        ) -> Result<Vec<KvPair>, LiteError> {
            Ok(Vec::new())
        }

        async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
            let mut data = self.data.lock().map_err(|_| LiteError::LockPoisoned)?;
            for op in ops {
                match op {
                    WriteOp::Put { key, value, .. } => {
                        data.insert(key.clone(), value.clone());
                    }
                    WriteOp::Delete { key, .. } => {
                        data.remove(key);
                    }
                }
            }
            Ok(())
        }

        async fn count(&self, _ns: Namespace) -> Result<u64, LiteError> {
            Ok(0)
        }

        async fn scan_range(
            &self,
            _ns: Namespace,
            _start: &[u8],
            _limit: usize,
        ) -> Result<Vec<KvPair>, LiteError> {
            Ok(Vec::new())
        }

        async fn scan_keys_range(
            &self,
            _ns: Namespace,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
            limit: usize,
        ) -> Result<Vec<Vec<u8>>, LiteError> {
            if limit == 0 {
                return Ok(Vec::new());
            }
            let data = self.data.lock().map_err(|_| LiteError::LockPoisoned)?;
            let mut keys = std::collections::BTreeSet::new();
            for key in data.keys().map(Vec::as_slice) {
                if start.is_some_and(|start| key < start) || end.is_some_and(|end| key >= end) {
                    continue;
                }
                keys.insert(key);
                if keys.len() > limit {
                    keys.pop_last();
                }
            }
            Ok(keys.into_iter().map(<[u8]>::to_vec).collect())
        }

        async fn scan_range_bounded(
            &self,
            _ns: Namespace,
            _start: Option<&[u8]>,
            _end: Option<&[u8]>,
            _limit: Option<usize>,
        ) -> Result<Vec<KvPair>, LiteError> {
            Ok(Vec::new())
        }
    }

    fn make_state() -> VectorState<RealMemStore> {
        let governor = crate::query::engine::test_governor();
        let memory =
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector);
        VectorState::new(Arc::new(RealMemStore::new()), 50, memory)
    }

    async fn populate_index(
        state: &VectorState<RealMemStore>,
        index_key: &crate::engine::vector::VectorIndexKey,
        dim: usize,
        n: usize,
    ) {
        {
            let mut indices = state.hnsw_indices.lock_or_recover();
            let index = indices
                .entry(index_key.clone())
                .or_insert_with(|| HnswIndex::new(dim, Default::default()));
            for i in 0..n {
                let v: Vec<f32> = (0..dim).map(|j| (i * dim + j) as f32 * 0.01).collect();
                index.insert(v).expect("insert ok");
            }
        }
        test_support::configure_graph(state, index_key);
        test_support::persist_graph(state, index_key).await;
    }

    #[tokio::test]
    async fn persist_then_restore_sq8() {
        let state = make_state();
        let key = VectorIndexKey::new("col_persist_sq8", "");
        const DIM: usize = 16;
        const N: usize = 3;

        populate_index(&state, &key, DIM, N).await;
        install_sidecar_for_index(&state, &key, CodecName::Sq8).expect("install ok");

        assert_eq!(
            state
                .codec_sidecars
                .lock_or_recover()
                .get(&key)
                .unwrap()
                .len(),
            N
        );

        persist_current(&state, &key).await;

        state.codec_sidecars.lock_or_recover().remove(&key);
        assert!(
            !state.codec_sidecars.lock_or_recover().contains_key(&key),
            "sidecar must be gone before restore"
        );

        let restored = try_restore_sidecar(&state, &key).await.expect("restore ok");
        assert!(restored, "try_restore_sidecar must return Ok(true)");

        let sidecars = state.codec_sidecars.lock_or_recover();
        let sidecar = sidecars.get(&key).expect("sidecar present after restore");
        assert_eq!(
            sidecar.len(),
            N,
            "restored sidecar must hold all {N} encoded entries"
        );
        assert_eq!(sidecar.codec_name(), CodecName::Sq8);
    }

    #[tokio::test]
    async fn try_restore_returns_false_when_no_persisted_bytes() {
        let state = make_state();
        let result = try_restore_sidecar(&state, &VectorIndexKey::new("nonexistent_col", ""))
            .await
            .expect("should not error when no bytes stored");
        assert!(!result, "expected Ok(false) when nothing is persisted");
    }

    #[tokio::test]
    async fn try_restore_returns_err_on_corrupt_bytes() {
        let state = make_state();
        let key = VectorIndexKey::new("col_corrupt", "");
        populate_index(&state, &key, 4, 1).await;
        let storage_key = sidecar_storage_key(&key).unwrap();
        state
            .storage
            .write_raw(&storage_key, b"GARBAGE_NOT_A_SIDECAR".to_vec());

        let result = try_restore_sidecar(&state, &key).await;
        assert!(
            result.is_err(),
            "corrupt bytes must return Err, got: {result:?}"
        );
    }

    /// Write the live sidecar the way a flush checkpoint does.
    async fn persist_current(state: &VectorState<RealMemStore>, key: &VectorIndexKey) {
        let stamp = state
            .graph_revisions
            .lock_or_recover()
            .get(key)
            .cloned()
            .expect("graph stamp");
        let op = prepare_current_sidecar_write(state, key, &stamp)
            .expect("prepare ok")
            .expect("a current sidecar");
        state.storage.batch_write(&[op]).await.expect("persist ok");
    }

    #[tokio::test]
    async fn no_live_sidecar_prepares_no_write() {
        let state = make_state();
        let key = VectorIndexKey::new("no_sidecar_key", "");
        populate_index(&state, &key, 4, 1).await;
        let stamp = state
            .graph_revisions
            .lock_or_recover()
            .get(&key)
            .cloned()
            .expect("graph stamp");
        let op = prepare_current_sidecar_write(&state, &key, &stamp).expect("prepare ok");
        assert!(
            op.is_none(),
            "a flush with no live sidecar writes no sidecar record"
        );
    }
}
