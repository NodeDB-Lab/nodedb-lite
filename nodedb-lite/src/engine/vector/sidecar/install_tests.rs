// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::engine::vector::{VectorIndexKey, test_support};
use std::sync::Arc;

use async_trait::async_trait;
use nodedb_types::Namespace;
use nodedb_types::VectorQuantization;
use nodedb_vector::HnswIndex;

use nodedb_types::collection_config::VectorPrimaryConfig;

use crate::engine::vector::state::VectorState;
use crate::error::LiteError;
use crate::storage::engine::{KvPair, StorageEngine, WriteOp};

// ── minimal in-memory StorageEngine stub ──────────────────────────────────

struct MemStore;

#[async_trait]
impl StorageEngine for MemStore {
    async fn get(&self, _ns: Namespace, _key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        Ok(None)
    }

    async fn put(&self, _ns: Namespace, _key: &[u8], _value: &[u8]) -> Result<(), LiteError> {
        Ok(())
    }

    async fn delete(&self, _ns: Namespace, _key: &[u8]) -> Result<(), LiteError> {
        Ok(())
    }

    async fn scan_prefix_from_budgeted(
        &self,
        _: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        _: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        if max_records > 0 {
            crate::storage::engine::check_prefix_cursor(prefix, after_key)?;
        }
        Ok(crate::storage::engine::PrefixScan::default())
    }
    async fn scan_prefix(&self, _ns: Namespace, _prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        Ok(Vec::new())
    }

    async fn batch_write(&self, _ops: &[WriteOp]) -> Result<(), LiteError> {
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
        _start: Option<&[u8]>,
        _end: Option<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        Ok(Vec::new())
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

fn make_state() -> VectorState<MemStore> {
    let governor = crate::query::engine::test_governor();
    let memory = crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector);
    VectorState::new(Arc::new(MemStore), 50, memory)
}

fn populate_index(
    state: &VectorState<MemStore>,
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
            index.insert(v).expect("insert should not fail in tests");
        }
    }
    test_support::configure_graph(state, index_key);
}

fn register_config(
    state: &VectorState<MemStore>,
    index_key: &crate::engine::vector::VectorIndexKey,
    quantization: VectorQuantization,
) {
    let cfg = VectorPrimaryConfig {
        quantization,
        ..Default::default()
    };
    state
        .per_index_config
        .lock_or_recover()
        .insert(index_key.clone(), cfg);
}

#[test]
fn install_sq8_then_sidecar_populated() {
    let state = make_state();
    let key = VectorIndexKey::new("col_sq8", "");
    populate_index(&state, &key, 16, 10);

    install_sidecar_for_index(&state, &key, CodecName::Sq8).expect("sq8 install should succeed");

    let sidecars = state.codec_sidecars.lock_or_recover();
    let sidecar = sidecars
        .get(&key)
        .expect("sidecar must exist after install");
    assert_eq!(sidecar.len(), 10, "all 10 vectors must be encoded");
    assert_eq!(sidecar.codec_name(), CodecName::Sq8);
}

#[test]
fn install_idempotent() {
    let state = make_state();
    let key = VectorIndexKey::new("col_idem", "");
    populate_index(&state, &key, 16, 8);

    install_sidecar_for_index(&state, &key, CodecName::Sq8).expect("first install ok");
    install_sidecar_for_index(&state, &key, CodecName::Sq8).expect("second install ok (no-op)");

    let sidecars = state.codec_sidecars.lock_or_recover();
    assert!(sidecars.contains_key(&key));
    assert_eq!(sidecars.get(&key).unwrap().len(), 8);
}

#[test]
fn install_missing_index_key_returns_bad_request() {
    let state = make_state();
    let err = install_sidecar_for_index(
        &state,
        &VectorIndexKey::new("nonexistent", ""),
        CodecName::Binary,
    )
    .expect_err("should fail for missing index");
    assert!(
        matches!(err, LiteError::BadRequest { .. }),
        "expected BadRequest, got {err:?}"
    );
    assert!(err.to_string().contains("no HNSW index"));
}

#[test]
fn install_pq_indivisible_dim_returns_bad_request() {
    let state = make_state();
    let key = VectorIndexKey::new("col_pq_bad_dim", "");
    populate_index(&state, &key, 33, 8);
    let err = install_sidecar_for_index(&state, &key, CodecName::Pq)
        .expect_err("PQ with dim=33 should fail");
    assert!(
        matches!(err, LiteError::BadRequest { .. }),
        "expected BadRequest, got {err:?}"
    );
    assert!(err.to_string().contains("divisible by 8"));
}

#[test]
fn ensure_sidecar_no_config_returns_false() {
    let state = make_state();
    let result = ensure_sidecar(&state, &VectorIndexKey::new("no_config_col", ""))
        .expect("should not err when no config");
    assert!(
        !result,
        "expected Ok(false) when per_index_config has no entry"
    );
    assert!(
        state.codec_sidecars.lock_or_recover().is_empty(),
        "no sidecar should be created"
    );
}

#[test]
fn ensure_sidecar_quantization_none_returns_false() {
    let state = make_state();
    register_config(
        &state,
        &VectorIndexKey::new("col_none_quant", ""),
        VectorQuantization::None,
    );
    let result = ensure_sidecar(&state, &VectorIndexKey::new("col_none_quant", ""))
        .expect("should not err for None quantization");
    assert!(!result, "expected Ok(false) for None quantization");
    assert!(state.codec_sidecars.lock_or_recover().is_empty());
}

#[test]
fn ensure_sidecar_sq8_creates_sidecar() {
    let state = make_state();
    let key = VectorIndexKey::new("col_sq8_ensure", "");
    populate_index(&state, &key, 16, 5);
    register_config(&state, &key, VectorQuantization::Sq8);

    let result = ensure_sidecar(&state, &key).expect("sq8 ensure_sidecar should succeed");
    assert!(result, "expected Ok(true) after sidecar creation");
    assert!(
        state.codec_sidecars.lock_or_recover().contains_key(&key),
        "sidecar must be present in codec_sidecars"
    );
}

#[test]
fn ensure_sidecar_idempotent() {
    let state = make_state();
    let key = VectorIndexKey::new("col_ensure_idem", "");
    populate_index(&state, &key, 16, 4);
    register_config(&state, &key, VectorQuantization::Binary);

    let r1 = ensure_sidecar(&state, &key).expect("first call ok");
    assert!(r1);
    let len_after_first = state
        .codec_sidecars
        .lock_or_recover()
        .get(&key)
        .unwrap()
        .len();

    let r2 = ensure_sidecar(&state, &key).expect("second call ok");
    assert!(r2, "second call must still return Ok(true)");
    let len_after_second = state
        .codec_sidecars
        .lock_or_recover()
        .get(&key)
        .unwrap()
        .len();
    assert_eq!(
        len_after_first, len_after_second,
        "sidecar must not be replaced on second call"
    );
}

/// Ternary and OPQ train through the shared crate's rerank codecs, as
/// Origin's do.
#[test]
fn ensure_sidecar_trains_ternary_and_opq() {
    for (key, quantization, name) in [
        (
            "col_ternary",
            VectorQuantization::Ternary,
            CodecName::Ternary,
        ),
        ("col_opq", VectorQuantization::Opq, CodecName::Opq),
    ] {
        let state = make_state();
        let key = VectorIndexKey::new(key, "");
        populate_index(&state, &key, 16, 40);
        register_config(&state, &key, quantization);
        assert!(ensure_sidecar(&state, &key).expect("sidecar installs"));
        let sidecars = state.codec_sidecars.lock_or_recover();
        let sidecar = sidecars.get(&key).expect("sidecar present");
        assert_eq!(sidecar.codec_name(), name);
        assert_eq!(sidecar.len(), 40, "every live vector is encoded");
    }
}

#[test]
fn install_opq_indivisible_dim_returns_bad_request() {
    let state = make_state();
    let key = VectorIndexKey::new("col_opq_bad_dim", "");
    populate_index(&state, &key, 12, 40);
    let err =
        install_sidecar_for_index(&state, &key, CodecName::Opq).expect_err("OPQ with dim=12 fails");
    assert!(matches!(err, LiteError::BadRequest { .. }), "{err:?}");
    assert!(err.to_string().contains("OPQ requires dim divisible by 8"));
}
