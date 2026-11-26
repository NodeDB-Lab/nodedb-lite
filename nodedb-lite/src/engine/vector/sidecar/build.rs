// SPDX-License-Identifier: Apache-2.0

//! Build a private quantized sidecar from a checked graph.

use std::sync::Arc;

use nodedb_vector::rerank::codec::RerankCodec;
use nodedb_vector::rerank::codecs::bbq::DEFAULT_OVERSAMPLE;
use nodedb_vector::rerank::codecs::rabitq::DEFAULT_ROTATION_SEED;
use nodedb_vector::rerank::codecs::{
    BbqRerank, BinaryRerank, OpqRerank, PqRerank, RaBitQRerank, Sq8Rerank, TernaryRerank,
};
use nodedb_vector::rerank::{CodecName, CodecSidecar};

use crate::{
    engine::vector::{HnswIndex, VectorIndexKey},
    error::LiteError,
};
use nodedb_mem::ScopedMemory;

const MAX_TRAINING_SAMPLES: usize = 10_000;
const PQ_SUBSPACES: usize = 8;

/// Refuse a codec that cannot encode vectors of width `dim`.
///
/// A source write checks this before commit, so the sidecar built after commit accepts the width.
pub(crate) fn check_codec(codec_name: CodecName, dim: usize) -> Result<(), LiteError> {
    let name = match codec_name {
        CodecName::Pq => "PQ",
        CodecName::Opq => "OPQ",
        CodecName::Sq8
        | CodecName::Binary
        | CodecName::RaBitQ
        | CodecName::Bbq
        | CodecName::Ternary => return Ok(()),
    };
    if dim.is_multiple_of(PQ_SUBSPACES) {
        return Ok(());
    }
    Err(LiteError::BadRequest {
        detail: format!(
            "install sidecar: {name} requires dim divisible by {PQ_SUBSPACES}, got dim={dim}"
        ),
    })
}

pub(crate) fn build_sidecar(
    index: &HnswIndex,
    index_key: &VectorIndexKey,
    codec_name: CodecName,
    memory: &ScopedMemory,
) -> Result<CodecSidecar, LiteError> {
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

    check_codec(codec_name, dim)?;
    let mut codec = match codec_name {
        CodecName::Sq8 => AnyCodec::Sq8(Sq8Rerank::new(dim)),
        CodecName::Binary => AnyCodec::Binary(BinaryRerank::new(dim)),
        CodecName::Pq => AnyCodec::Pq(PqRerank::new(dim, PQ_SUBSPACES, 256, memory.clone())),
        CodecName::RaBitQ => AnyCodec::RaBitQ(RaBitQRerank::new(dim, DEFAULT_ROTATION_SEED)),
        CodecName::Bbq => AnyCodec::Bbq(BbqRerank::new(dim, DEFAULT_OVERSAMPLE)),
        CodecName::Ternary => AnyCodec::Ternary(TernaryRerank::new(dim)),
        CodecName::Opq => AnyCodec::Opq(OpqRerank::new(dim, PQ_SUBSPACES)),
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

    Ok(sidecar)
}
