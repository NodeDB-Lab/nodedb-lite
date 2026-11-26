// SPDX-License-Identifier: Apache-2.0

//! Vector index parameter changes, statistics, and retirement.

use std::sync::Arc;

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::vector_distance::DistanceMetric;

use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::resident::lock_resident;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::adapter::LitePhysicalFut;

/// Resolve a string metric name (from `SetParams::metric`) to `DistanceMetric`.
fn parse_metric(s: &str) -> Result<DistanceMetric, LiteError> {
    match s.to_lowercase().as_str() {
        "l2" | "euclidean" => Ok(DistanceMetric::L2),
        "cosine" => Ok(DistanceMetric::Cosine),
        "innerproduct" | "inner_product" | "dot" => Ok(DistanceMetric::InnerProduct),
        "manhattan" | "l1" => Ok(DistanceMetric::Manhattan),
        "chebyshev" | "linf" => Ok(DistanceMetric::Chebyshev),
        "hamming" => Ok(DistanceMetric::Hamming),
        "jaccard" => Ok(DistanceMetric::Jaccard),
        "pearson" => Ok(DistanceMetric::Pearson),
        other => Err(LiteError::BadRequest {
            detail: format!(
                "SetParams: unknown metric '{other}'; expected l2, cosine, inner_product, \
                 manhattan, chebyshev, hamming, jaccard, or pearson"
            ),
        }),
    }
}

fn checked_dimension(dim: usize) -> Result<u32, LiteError> {
    u32::try_from(dim).map_err(|_| LiteError::BadRequest {
        detail: format!("SetParams: dimension {dim} exceeds u32; choose a smaller dimension"),
    })
}

/// Persist parameters and a privately rebuilt graph before publishing them.
pub(super) fn vector_set_params<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    index_key: VectorIndexKey,
    dim: usize,
    m: usize,
    ef_construction: usize,
    metric_str: String,
) -> Result<LitePhysicalFut<'a>, LiteError>
where
    S: StorageEngine + 'a,
{
    let metric = parse_metric(&metric_str)?;
    let dim_u32 = checked_dimension(dim)?;
    let m = u8::try_from(m).map_err(|_| LiteError::BadRequest {
        detail: format!("SetParams: m {m} exceeds u8; choose a smaller value"),
    })?;
    let ef_construction = u16::try_from(ef_construction).map_err(|_| LiteError::BadRequest {
        detail: format!(
            "SetParams: ef_construction {ef_construction} exceeds u16; choose a smaller value"
        ),
    })?;
    let vector_state = Arc::clone(&engine.vector_state);
    Ok(Box::pin(async move {
        let guard = if permit.is_none() {
            Some(engine.fts_state.admit_mutation().await?)
        } else {
            None
        };
        let result = async {
            let saved = vector_state
                .index_configs
                .lock_or_recover()
                .get(&index_key)
                .cloned();
            let effective_dim = if dim == 0 {
                saved.as_ref().map_or(0, |config| config.dim)
            } else {
                dim
            };
            let mut primary = saved
                .as_ref()
                .and_then(|config| config.primary.clone())
                .or_else(|| {
                    vector_state
                        .per_index_config
                        .lock_or_recover()
                        .get(&index_key)
                        .cloned()
                })
                .unwrap_or_default();
            primary.dim = if dim == 0 {
                checked_dimension(effective_dim)?
            } else {
                dim_u32
            };
            primary.vector_field = index_key.field().to_owned();
            primary.m = m;
            primary.ef_construction = ef_construction;
            primary.metric = metric;
            if let Some(saved) = &saved {
                primary.storage_dtype = saved.params.dtype;
            }
            let params = crate::engine::vector::durable::params_for_primary(&primary);
            let candidate = crate::engine::vector::prepare_reconfigured_index(
                &vector_state,
                &index_key,
                effective_dim,
                params.clone(),
            )
            .await?;
            let actual_dim = candidate
                .index
                .as_ref()
                .map_or(effective_dim, |index| index.dim());
            primary.dim = checked_dimension(actual_dim)?;
            let config = if let Some(mut config) = candidate.source_config {
                config.advance()?;
                config.dim = actual_dim;
                config.params = params;
                config.primary = Some(primary);
                config
            } else {
                crate::engine::vector::durable::StoredVectorConfig::new(
                    actual_dim,
                    params,
                    Some(primary),
                )?
            };
            let sidecar_delete = crate::storage::engine::WriteOp::Delete {
                ns: nodedb_types::Namespace::Vector,
                key: index_key.sidecar_key()?,
            };
            if let Some(index) = candidate.index {
                let mut prepared =
                    crate::engine::vector::checkpoint::prepare_checkpoint_with_metadata(
                        &index_key,
                        &index,
                        config,
                        false,
                        &candidate.ids,
                        &candidate.spans,
                    )?;
                prepared.ops.push(sidecar_delete);
                vector_state.storage.batch_write(&prepared.ops).await?;
                let mut indices = vector_state.hnsw_indices.lock_or_recover();
                prepared.publish(&vector_state, &index_key);
                vector_state
                    .vector_id_map
                    .lock_or_recover()
                    .replace_index(&index_key, candidate.ids);
                vector_state
                    .node_spans
                    .lock_or_recover()
                    .replace_index(&index_key, candidate.spans);
                indices.insert(index_key.clone(), index);
                vector_state.evicted.lock_or_recover().remove(&index_key);
                vector_state
                    .codec_sidecars
                    .lock_or_recover()
                    .remove(&index_key);
                vector_state
                    .sidecar_revisions
                    .lock_or_recover()
                    .remove(&index_key);
            } else {
                vector_state
                    .storage
                    .batch_write(&[config.put_op(&index_key)?, sidecar_delete])
                    .await?;
                config.publish(&vector_state, &index_key);
                vector_state
                    .codec_sidecars
                    .lock_or_recover()
                    .remove(&index_key);
                vector_state
                    .sidecar_revisions
                    .lock_or_recover()
                    .remove(&index_key);
            }
            Ok(QueryResult {
                columns: vec![],
                rows: vec![],
                rows_affected: 0,
                command: None,
            })
        }
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    }))
}

/// Return minimal live stats from the in-memory HNSW index.
pub(super) fn vector_query_stats<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    index_key: VectorIndexKey,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    let vector_state = Arc::clone(&engine.vector_state);
    Box::pin(async move {
        let columns = vec![
            "node_count".to_string(),
            "dim".to_string(),
            "dtype".to_string(),
            "metric".to_string(),
        ];
        let indices = lock_resident(&vector_state, &index_key).await?;
        let rows = if let Some(idx) = indices.get(&index_key) {
            let p = idx.params();
            vec![vec![
                Value::Integer(idx.len() as i64),
                Value::Integer(idx.dim() as i64),
                Value::String(format!("{:?}", p.dtype)),
                Value::String(format!("{:?}", p.metric)),
            ]]
        } else {
            vec![]
        };
        Ok(QueryResult {
            columns,
            rows,
            rows_affected: 0,
            command: None,
        })
    })
}

/// Tear down one vector index: its in-memory graph, id-map entries, build
/// params, codec sidecar, persisted checkpoint, and the durable per-document
/// vectors it was built from.
///
/// The durable rows MUST go too. They are the source of truth the index is
/// rebuilt from, so leaving them behind would make the next open silently
/// resurrect the index that was just dropped.
pub(super) fn vector_drop_index<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    index_key: VectorIndexKey,
) -> Result<LitePhysicalFut<'a>, LiteError>
where
    S: StorageEngine + 'a,
{
    let vector_state = Arc::clone(&engine.vector_state);
    Ok(Box::pin(async move {
        let guard = if permit.is_none() {
            Some(engine.fts_state.admit_mutation().await?)
        } else {
            None
        };
        let result = async {
            let existed = vector_state
                .hnsw_indices
                .lock_or_recover()
                .contains_key(&index_key)
                || vector_state.evicted.lock_or_recover().contains(&index_key)
                || vector_state
                    .index_configs
                    .lock_or_recover()
                    .contains_key(&index_key);
            let mut ops = crate::engine::vector::durable::delete_collection_ops(
                &*vector_state.storage,
                &index_key,
            )
            .await?;
            // The head's and the ledger's segments move to the dropped row in the batch that deletes the head.
            #[cfg(not(target_arch = "wasm32"))]
            let segments = vector_state.storage.as_vector_segment_ext();
            #[cfg(not(target_arch = "wasm32"))]
            if segments.is_some() {
                ops.extend(
                    crate::engine::vector::segment_retire::stage_drop(
                        &*vector_state.storage,
                        &index_key,
                    )
                    .await?,
                );
            }
            for key in [
                index_key.checkpoint_key()?,
                index_key.config_key()?,
                index_key.sidecar_key()?,
            ] {
                ops.push(crate::storage::engine::WriteOp::Delete {
                    ns: nodedb_types::Namespace::Vector,
                    key,
                });
            }
            vector_state.storage.batch_write(&ops).await?;
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(segments) = segments {
                crate::engine::vector::segment_retire::drain_dropped(
                    &*vector_state.storage,
                    segments,
                )
                .await?;
            }

            vector_state
                .hnsw_indices
                .lock_or_recover()
                .remove(&index_key);
            vector_state.evicted.lock_or_recover().remove(&index_key);
            vector_state
                .cold_tombstones
                .lock_or_recover()
                .remove(&index_key);
            vector_state.unloadable.lock_or_recover().remove(&index_key);
            vector_state
                .vector_id_map
                .lock_or_recover()
                .remove_index(&index_key);
            vector_state
                .node_spans
                .lock_or_recover()
                .forget_index(&index_key);
            vector_state
                .index_configs
                .lock_or_recover()
                .remove(&index_key);
            vector_state
                .graph_revisions
                .lock_or_recover()
                .remove(&index_key);
            vector_state
                .per_index_config
                .lock_or_recover()
                .remove(&index_key);
            vector_state
                .codec_sidecars
                .lock_or_recover()
                .remove(&index_key);

            tracing::info!(index_key = %index_key, existed, "vector index dropped");
            Ok(nodedb_types::result::QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: u64::from(existed),
                command: None,
            })
        }
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    }))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::storage::vector_segment_ext::VectorSegmentExt;
    use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};
    use nodedb_client::NodeDb;
    use nodedb_types::Namespace;

    async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
        let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
            .await
            .unwrap();
        NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                auto_compact_ms: 0,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap()
    }

    async fn head_segment(db: &NodeDbLite<PagedbStorageDefault>, key: &VectorIndexKey) -> String {
        let raw = key.checkpoint_key().unwrap();
        let envelope = db
            .storage
            .get(Namespace::Vector, &raw)
            .await
            .unwrap()
            .unwrap();
        let graph = crate::engine::vector::checkpoint::decode_checkpoint(&raw, &envelope).unwrap();
        crate::engine::vector::checkpoint::backing_name(key, &graph.stamp).unwrap()
    }

    /// A drop deletes every segment of the index, and a recreated index under the same key leaks none of them.
    #[tokio::test]
    async fn a_dropped_index_leaves_no_segment_after_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("drop.pagedb");
        let key = VectorIndexKey::new("vectors", "");
        let db = open(&path).await;
        db.vector_insert("vectors", "a", &[1.0, 0.0], None)
            .await
            .unwrap();
        db.flush().await.unwrap();
        let first = head_segment(&db, &key).await;
        db.vector_insert("vectors", "b", &[0.0, 1.0], None)
            .await
            .unwrap();
        db.flush().await.unwrap();
        let second = head_segment(&db, &key).await;
        assert_ne!(first, second);
        assert!(
            db.storage
                .open_vector_segment(&second)
                .await
                .unwrap()
                .is_some()
        );
        // A segment write whose head never commits leaves a ledger name the drop must cover.
        let orphan = format!("{second}x");
        let intent = crate::engine::vector::segment_retire::write(
            db.storage.as_ref(),
            db.storage.as_ref(),
            &key,
            &orphan,
            Some((2, vec![vec![1.0, 1.0]], vec![7])),
        )
        .await
        .unwrap();
        assert!(intent.is_some());
        assert!(
            db.storage
                .open_vector_segment(&orphan)
                .await
                .unwrap()
                .is_some()
        );

        vector_drop_index(&db.query_engine, None, key.clone())
            .unwrap()
            .await
            .unwrap();
        db.shutdown().await;
        drop(db);

        let db = open(&path).await;
        for name in [&first, &second, &orphan] {
            assert!(
                db.storage
                    .open_vector_segment(name)
                    .await
                    .unwrap()
                    .is_none(),
                "segment {name} of the dropped index remains"
            );
        }
        for raw in [key.segment_ledger_key().unwrap(), b"vseg_dropped".to_vec()] {
            assert!(
                db.storage
                    .get(Namespace::Vector, &raw)
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        db.vector_insert("vectors", "c", &[1.0, 0.5], None)
            .await
            .unwrap();
        db.flush().await.unwrap();
        let recreated = head_segment(&db, &key).await;
        assert!(
            db.storage
                .open_vector_segment(&recreated)
                .await
                .unwrap()
                .is_some()
        );
        for name in [&first, &second, &orphan] {
            assert!(
                db.storage
                    .open_vector_segment(name)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let hits = db
            .vector_search("vectors", &[1.0, 0.5], 5, None, None)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
            ["c"]
        );
        db.shutdown().await;
    }
}
