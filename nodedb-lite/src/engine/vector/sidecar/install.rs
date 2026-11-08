// SPDX-License-Identifier: Apache-2.0

//! Per-index codec sidecar installation for Lite.
//!
//! Two entry points:
//!
//! - [`ensure_sidecar`] — driven by `VectorState.per_index_config`.  Given an
//!   `index_key`, looks up the registered quantization, maps it to a
//!   [`CodecName`], then delegates to [`install_sidecar_for_index`].  Returns
//!   `Ok(false)` when no codec is configured (caller skips the encode step).
//!
//! - [`install_sidecar_for_index`] — lower-level entry point used by the
//!   search path (`search.rs`) when a codec is requested at query time.  Lazily
//!   trains a quantization codec from the live vectors already in the HNSW index
//!   and populates `codec_sidecars`.  The operation is idempotent: a second call
//!   for the same `index_key` is a no-op (first-wins).

use std::sync::Arc;

use nodedb_types::VectorQuantization;
use nodedb_vector::rerank::codec::RerankCodec;
use nodedb_vector::rerank::codecs::bbq::DEFAULT_OVERSAMPLE;
use nodedb_vector::rerank::codecs::rabitq::DEFAULT_ROTATION_SEED;
use nodedb_vector::rerank::codecs::{
    BbqRerank, BinaryRerank, OpqRerank, PqRerank, RaBitQRerank, Sq8Rerank, TernaryRerank,
};
use nodedb_vector::rerank::{CodecName, CodecSidecar};

use crate::engine::vector::VectorState;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

/// Maximum number of sample vectors drawn from the HNSW index for codec
/// training.  Keeping this bounded avoids holding locks for an unbounded
/// amount of work while still giving the codec a representative sample.
const MAX_TRAINING_SAMPLES: usize = 10_000;

/// Map a [`VectorQuantization`] to its corresponding [`CodecName`].
///
/// Returns `None` when `quantization == None`: no sidecar is needed.
fn quant_to_codec_name(quantization: VectorQuantization) -> Option<CodecName> {
    match quantization {
        VectorQuantization::None => None,
        VectorQuantization::Sq8 => Some(CodecName::Sq8),
        VectorQuantization::Pq => Some(CodecName::Pq),
        VectorQuantization::Binary => Some(CodecName::Binary),
        VectorQuantization::RaBitQ => Some(CodecName::RaBitQ),
        VectorQuantization::Bbq => Some(CodecName::Bbq),
        VectorQuantization::Ternary => Some(CodecName::Ternary),
        VectorQuantization::Opq => Some(CodecName::Opq),
    }
}

/// Subspaces of a PQ or OPQ sidecar: one code byte per 8-wide slice.
const PQ_SUBSPACES: usize = 8;

/// Ensure a codec sidecar exists for `index_key` based on the collection's
/// registered [`VectorPrimaryConfig`] in `per_index_config`.
///
/// # Returns
///
/// - `Ok(true)` — a sidecar is now present for `index_key` (either newly
///   created or already existed before this call).
/// - `Ok(false)` — no codec is configured for this `index_key` (quantization
///   is `None`, or the collection has no `per_index_config` entry, or the
///   variant maps to no codec).  The caller should skip the encode step.
/// - `Err(LiteError::BadRequest)` — codec install failed (e.g. unsupported
///   codec variant, training failure, PQ dim constraint).
///
/// The call is idempotent: a pre-existing sidecar is never replaced.
pub(crate) fn ensure_sidecar<S: StorageEngine>(
    vector_state: &VectorState<S>,
    index_key: &crate::engine::vector::VectorIndexKey,
) -> Result<bool, LiteError> {
    // 1. Look up the quantization from per_index_config.
    let quantization = {
        let configs = vector_state.per_index_config.lock_or_recover();
        configs.get(index_key).map(|cfg| cfg.quantization)
    };

    let quantization = match quantization {
        None => return Ok(false),
        Some(q) => q,
    };

    // 2. Map quantization → codec name.  None means no sidecar is needed.
    let Some(codec_name) = quant_to_codec_name(quantization) else {
        return Ok(false);
    };

    // 3. Check if sidecar already exists — idempotency fast path.
    {
        let sidecars = vector_state.codec_sidecars.lock_or_recover();
        if sidecars.contains_key(index_key) {
            return Ok(true);
        }
    }

    // 4. Delegate to install_sidecar_for_index which gathers live vectors,
    //    trains the codec, and populates codec_sidecars.
    install_sidecar_for_index(vector_state, index_key, codec_name).map(|()| true)
}

/// Install (and populate) a codec sidecar for the HNSW index at `index_key`.
///
/// # Behaviour
///
/// 1. Acquires `codec_sidecars` lock.  If a sidecar already exists for
///    `index_key`, returns `Ok(())` immediately — first-wins, idempotent for
///    racing callers.
/// 2. Looks up the HNSW index.  Returns `LiteError::BadRequest` when missing.
/// 3. Constructs the codec for `codec_name` using the index's dimensionality.
/// 4. Collects up to [`MAX_TRAINING_SAMPLES`] live vectors and calls
///    `codec.train()`.  Returns `LiteError::BadRequest` on training failure.
/// 5. Encodes every live vector into the sidecar via `encode_and_insert`.
///    Returns `LiteError::Query` on encode failure (includes the failing id).
/// 6. Inserts the populated sidecar into `codec_sidecars`.
pub(crate) fn install_sidecar_for_index<S: StorageEngine>(
    vector_state: &VectorState<S>,
    index_key: &crate::engine::vector::VectorIndexKey,
    codec_name: CodecName,
) -> Result<(), LiteError> {
    // ── Step 1: idempotency check ─────────────────────────────────────────────
    {
        let sidecars = vector_state.codec_sidecars.lock_or_recover();
        if sidecars.contains_key(index_key) {
            return Ok(());
        }
    }

    // ── Step 2: HNSW lookup ──────────────────────────────────────────────────
    let indices = vector_state.hnsw_indices.lock_or_recover();
    let index = indices
        .get(index_key)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("install sidecar: no HNSW index for key '{index_key}'"),
        })?;

    let dim = index.dim();

    // ── Step 3: construct codec ───────────────────────────────────────────────
    enum AnyCodec {
        Sq8(Sq8Rerank),
        Binary(BinaryRerank),
        Pq(PqRerank),
        RaBitQ(RaBitQRerank),
        Bbq(BbqRerank),
        Ternary(TernaryRerank),
        Opq(OpqRerank),
    }

    impl AnyCodec {
        fn train(
            &mut self,
            samples: &[&[f32]],
        ) -> Result<(), nodedb_vector::rerank::types::RerankError> {
            match self {
                AnyCodec::Sq8(c) => c.train(samples),
                AnyCodec::Binary(c) => c.train(samples),
                AnyCodec::Pq(c) => c.train(samples),
                AnyCodec::RaBitQ(c) => c.train(samples),
                AnyCodec::Bbq(c) => c.train(samples),
                AnyCodec::Ternary(c) => c.train(samples),
                AnyCodec::Opq(c) => c.train(samples),
            }
        }

        fn into_arc(self) -> Arc<dyn RerankCodec> {
            match self {
                AnyCodec::Sq8(c) => Arc::new(c),
                AnyCodec::Binary(c) => Arc::new(c),
                AnyCodec::Pq(c) => Arc::new(c),
                AnyCodec::RaBitQ(c) => Arc::new(c),
                AnyCodec::Bbq(c) => Arc::new(c),
                AnyCodec::Ternary(c) => Arc::new(c),
                AnyCodec::Opq(c) => Arc::new(c),
            }
        }
    }

    let subspaced = |name: &str| {
        if dim % PQ_SUBSPACES != 0 {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "install sidecar: {name} requires dim divisible by {PQ_SUBSPACES}, \
                     got dim={dim}"
                ),
            });
        }
        Ok(())
    };
    let mut codec = match codec_name {
        CodecName::Sq8 => AnyCodec::Sq8(Sq8Rerank::new(dim)),
        CodecName::Binary => AnyCodec::Binary(BinaryRerank::new(dim)),
        CodecName::Pq => {
            subspaced("PQ")?;
            AnyCodec::Pq(PqRerank::new(
                dim,
                PQ_SUBSPACES,
                256,
                vector_state.memory.clone(),
            ))
        }
        CodecName::RaBitQ => AnyCodec::RaBitQ(RaBitQRerank::new(dim, DEFAULT_ROTATION_SEED)),
        CodecName::Bbq => AnyCodec::Bbq(BbqRerank::new(dim, DEFAULT_OVERSAMPLE)),
        CodecName::Ternary => AnyCodec::Ternary(TernaryRerank::new(dim)),
        CodecName::Opq => {
            subspaced("OPQ")?;
            AnyCodec::Opq(OpqRerank::new(dim, PQ_SUBSPACES))
        }
    };

    // ── Steps 4 & 5: gather samples, train, encode all live vectors ───────────

    // Collect bounded owned samples while the index lock protects the graph.
    // Training and encoding use the same resident snapshot.
    let total = index.len();
    let node_count = u32::try_from(total).map_err(|_| LiteError::Corrupted {
        detail: format!("vector index {index_key} exceeds node IDs; export and rebuild"),
    })?;
    let sample_cap = MAX_TRAINING_SAMPLES.min(total);

    let mut samples: Vec<Vec<f32>> = Vec::with_capacity(sample_cap);
    for id in 0..node_count {
        if !index.is_deleted(id) {
            samples.push(index.materialize_vector(id)?);
            if samples.len() >= sample_cap {
                break;
            }
        }
    }

    let sample_slices: Vec<&[f32]> = samples.iter().map(Vec::as_slice).collect();

    codec
        .train(&sample_slices)
        .map_err(|e| LiteError::BadRequest {
            detail: format!("install sidecar: codec train failed: {e}"),
        })?;

    // Build the sidecar and encode every live vector into it.
    let mut sidecar = CodecSidecar::new(codec.into_arc());

    // `index.len()` is total slots (including deleted); filter via `is_deleted`.
    for id in 0..node_count {
        if !index.is_deleted(id) {
            let vector = index.materialize_vector(id)?;
            sidecar.encode_and_insert(id, &vector).map_err(|e| {
                LiteError::Query(format!(
                    "install sidecar: encode_and_insert failed for id={id}: {e}"
                ))
            })?;
        }
    }

    // ── Step 6: insert sidecar ────────────────────────────────────────────────
    // Drop the indices lock before re-acquiring sidecars to maintain lock
    // order (sidecars-first) and avoid deadlock.
    drop(indices);

    let mut sidecars = vector_state.codec_sidecars.lock_or_recover();
    // Second idempotency check: another caller might have raced us.
    sidecars.entry(index_key.clone()).or_insert(sidecar);
    drop(sidecars);
    crate::engine::vector::sidecar::mark_sidecar_current(vector_state, index_key);

    Ok(())
}

#[cfg(test)]
#[path = "install_tests.rs"]
mod tests;
