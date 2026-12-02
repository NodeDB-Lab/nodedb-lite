//! Complete native source checkpoints and private candidates.

use super::TimeseriesEngine;
use crate::{
    error::LiteError,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

const KEY: &[u8] = b"native_timeseries_source_v1";

impl TimeseriesEngine {
    pub fn preparation(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.preparation)
    }

    pub(crate) fn reserve_source_memory(
        &mut self,
        governor: Arc<nodedb_mem::MemoryGovernor>,
        encoded_bytes: usize,
    ) -> Result<(), LiteError> {
        let bytes = self
            .collections
            .values()
            .map(|collection| {
                let row_buffers =
                    collection
                        .timestamps
                        .capacity()
                        .saturating_mul(std::mem::size_of::<i64>())
                        .saturating_add(
                            collection
                                .values
                                .capacity()
                                .saturating_mul(std::mem::size_of::<f64>()),
                        )
                        .saturating_add(collection.series_ids.capacity().saturating_mul(
                            std::mem::size_of::<nodedb_types::timeseries::SeriesId>(),
                        ));
                let partition_buffers =
                    collection
                        .partitions
                        .iter()
                        .fold(0usize, |bytes, partition| {
                            bytes
                                .saturating_add(partition.ts_block.capacity())
                                .saturating_add(partition.val_block.capacity())
                                .saturating_add(partition.series_block.capacity())
                                .saturating_add(partition.key_prefix.capacity())
                        });
                row_buffers
                    .saturating_add(partition_buffers)
                    .saturating_add(
                        collection
                            .partitions
                            .capacity()
                            .saturating_mul(std::mem::size_of::<super::core::FlushedPartition>()),
                    )
            })
            .fold(0usize, usize::saturating_add)
            .saturating_add(self.catalog.memory_bytes())
            .saturating_add(encoded_bytes);
        let memory = nodedb_mem::ScopedMemory::new(
            governor,
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Timeseries,
        );
        let reservation = memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!("native timeseries candidate needs {bytes} bytes: {error}. Increase the timeseries memory budget"),
        })?;
        self.reservations.push(reservation);
        Ok(())
    }

    /// Charge the resident buffers and catalog of a restored engine. The
    /// checkpoint encoding is not resident after restore, so it is not
    /// charged: an empty engine holds no memory.
    pub(crate) fn account_restored(
        &mut self,
        governor: Arc<nodedb_mem::MemoryGovernor>,
    ) -> Result<(), LiteError> {
        self.reserve_source_memory(governor, 0)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn replace_partition(
        &mut self,
        collection: &str,
        replacement: super::FlushResult,
    ) -> Result<(), LiteError> {
        let exists = self.collections.get(collection).is_some_and(|state| {
            state
                .partitions
                .iter()
                .any(|partition| partition.key_prefix == replacement.key_prefix)
        });
        if !exists {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "native downsample partition '{}' does not exist in '{collection}': read a current partition",
                    replacement.key_prefix
                ),
            });
        }
        let timestamps = Self::decode_timestamps(&replacement.ts_block);
        let values = Self::decode_values(&replacement.val_block);
        let series = Self::decode_series_ids(&replacement.series_block);
        if timestamps.len() != values.len()
            || timestamps.len() != series.len()
            || timestamps.len() as u64 != replacement.meta.row_count
            || series.iter().any(|id| self.catalog.get(*id).is_none())
        {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "native downsample partition '{}' has inconsistent blocks: supply matching timestamps, values, series and row count",
                    replacement.key_prefix
                ),
            });
        }
        let replacement = super::core::FlushedPartition {
            key_prefix: replacement.key_prefix,
            meta: replacement.meta,
            ts_block: replacement.ts_block,
            val_block: replacement.val_block,
            series_block: replacement.series_block,
        };
        replacement.decode_rows()?;
        if let Some(coll) = self.collections.get_mut(collection)
            && let Some(partition) = Arc::make_mut(coll)
                .partitions
                .iter_mut()
                .find(|partition| partition.key_prefix == replacement.key_prefix)
        {
            *partition = replacement;
        }
        Ok(())
    }

    pub(crate) fn checkpoint_write(&self) -> Result<WriteOp, LiteError> {
        Ok(WriteOp::Put {
            ns: Namespace::Meta,
            key: KEY.to_vec(),
            value: self.checkpoint()?,
        })
    }

    fn checkpoint(&self) -> Result<Vec<u8>, LiteError> {
        sonic_rs::to_vec(self).map_err(|error| LiteError::Serialization {
            detail: format!("native timeseries checkpoint encoding: {error}"),
        })
    }

    pub(crate) fn detached_snapshot(&self) -> Result<Self, LiteError> {
        let mut snapshot = self.candidate()?;
        snapshot.preparation = Arc::new(tokio::sync::Mutex::new(()));
        snapshot.sync_published();
        Ok(snapshot)
    }

    pub(crate) fn candidate(&self) -> Result<Self, LiteError> {
        let mut candidate: Self = sonic_rs::from_slice(&self.checkpoint()?).map_err(|error| {
            LiteError::Serialization {
                detail: format!("native timeseries candidate decoding: {error}"),
            }
        })?;
        candidate.preparation = self.preparation();
        candidate.battery_state = self.battery_state;
        Ok(candidate)
    }

    pub(crate) async fn restore<S: StorageEngine>(storage: &S) -> Result<Self, LiteError> {
        match storage.get(Namespace::Meta, KEY).await? {
            Some(bytes) => {
                let restored: Self =
                    sonic_rs::from_slice(&bytes).map_err(|error| LiteError::Storage {
                        detail: format!("native timeseries checkpoint decoding: {error}"),
                    })?;
                for (name, collection) in &restored.collections {
                    if collection.timestamps.len() != collection.values.len()
                        || collection.timestamps.len() != collection.series_ids.len()
                        || collection.memory_bytes != collection.timestamps.len().saturating_mul(24)
                        || collection
                            .series_ids
                            .iter()
                            .any(|id| restored.catalog.get(*id).is_none())
                    {
                        return Err(LiteError::Storage {
                            detail: format!(
                                "native timeseries checkpoint has inconsistent collection '{name}': restore a valid checkpoint"
                            ),
                        });
                    }
                }
                for (name, collection) in &restored.collections {
                    for partition in &collection.partitions {
                        let rows = partition.decode_rows()?;
                        if rows.iter().any(|row| restored.catalog.get(row.2).is_none()) {
                            return Err(LiteError::Storage {
                                detail: format!(
                                    "native timeseries checkpoint partition '{}' in '{name}' names an unknown series: restore a valid checkpoint",
                                    partition.key_prefix
                                ),
                            });
                        }
                    }
                }
                restored.sync_published();
                Ok(restored)
            }
            None => Ok(Self::new()),
        }
    }

    pub(crate) fn contains_lsn(&self, collection: &str, lsn: u64) -> bool {
        self.seen_lsns.contains(&(collection.to_owned(), lsn))
    }

    pub(crate) fn record_lsn(&mut self, collection: &str, lsn: u64) {
        self.seen_lsns.insert((collection.to_owned(), lsn));
    }
}

pub(super) mod float {
    use super::*;
    pub fn serialize<S: serde::Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        value.to_bits().serialize(serializer)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        u64::deserialize(deserializer).map(f64::from_bits)
    }
}

pub(super) mod optional_float {
    use super::*;
    pub fn serialize<S: serde::Serializer>(
        value: &Option<f64>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.map(f64::to_bits).serialize(serializer)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<f64>, D::Error> {
        Option::<u64>::deserialize(deserializer).map(|value| value.map(f64::from_bits))
    }
}

pub(super) mod float_vec {
    use super::*;
    pub fn serialize<S: serde::Serializer>(
        values: &[f64],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(values.iter().map(|value| value.to_bits()))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<f64>, D::Error> {
        Vec::<u64>::deserialize(deserializer)
            .map(|values| values.into_iter().map(f64::from_bits).collect())
    }
}

pub(super) mod arc_map {
    use super::*;
    pub fn serialize<K: Serialize, V: Serialize, S: serde::Serializer>(
        map: &HashMap<K, Arc<V>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut state = serializer.serialize_map(Some(map.len()))?;
        for (k, v) in map {
            state.serialize_entry(k, v.as_ref())?;
        }
        state.end()
    }
    pub fn deserialize<
        'de,
        K: Deserialize<'de> + Eq + std::hash::Hash,
        V: Deserialize<'de>,
        D: serde::Deserializer<'de>,
    >(
        deserializer: D,
    ) -> Result<HashMap<K, Arc<V>>, D::Error> {
        HashMap::<K, V>::deserialize(deserializer)
            .map(|map| map.into_iter().map(|(k, v)| (k, Arc::new(v))).collect())
    }
}

pub(super) mod arc_value {
    use super::*;
    pub fn serialize<V: Serialize, S: serde::Serializer>(
        value: &Arc<V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.as_ref().serialize(serializer)
    }
    pub fn deserialize<'de, V: Deserialize<'de>, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Arc<V>, D::Error> {
        V::deserialize(deserializer).map(Arc::new)
    }
}

pub(super) mod pairs {
    use super::*;
    pub fn serialize<K: Serialize, V: Serialize, S: serde::Serializer>(
        map: &HashMap<K, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(map.iter())
    }
    pub fn deserialize<
        'de,
        K: Deserialize<'de> + Eq + std::hash::Hash,
        V: Deserialize<'de>,
        D: serde::Deserializer<'de>,
    >(
        deserializer: D,
    ) -> Result<HashMap<K, V>, D::Error> {
        Vec::<(K, V)>::deserialize(deserializer).map(|pairs| pairs.into_iter().collect())
    }
}

pub(super) mod materialized {
    use super::super::continuous_agg::MaterializedBucket;
    use super::*;
    type Buckets = HashMap<(i64, String), MaterializedBucket>;
    pub fn serialize<S: serde::Serializer>(
        map: &HashMap<String, Buckets>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        map.iter()
            .map(|(name, buckets)| (name, buckets.iter().collect::<Vec<_>>()))
            .collect::<Vec<_>>()
            .serialize(serializer)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<HashMap<String, Buckets>, D::Error> {
        Vec::<(String, Vec<((i64, String), MaterializedBucket)>)>::deserialize(deserializer).map(
            |entries| {
                entries
                    .into_iter()
                    .map(|(name, buckets)| (name, buckets.into_iter().collect()))
                    .collect()
            },
        )
    }
}

macro_rules! sketch {
    ($module:ident, $kind:ty) => {
        pub(super) mod $module {
            use super::*;
            pub fn serialize<S: serde::Serializer>(
                value: &Option<$kind>,
                serializer: S,
            ) -> Result<S::Ok, S::Error> {
                value
                    .as_ref()
                    .map(zerompk::to_msgpack_vec)
                    .transpose()
                    .map_err(serde::ser::Error::custom)?
                    .serialize(serializer)
            }
            pub fn deserialize<'de, D: serde::Deserializer<'de>>(
                deserializer: D,
            ) -> Result<Option<$kind>, D::Error> {
                Option::<Vec<u8>>::deserialize(deserializer)?
                    .map(|bytes| zerompk::from_msgpack(&bytes).map_err(serde::de::Error::custom))
                    .transpose()
            }
        }
    };
}
sketch!(hll, nodedb_types::approx::HyperLogLog);
sketch!(tdigest, nodedb_types::approx::TDigest);
sketch!(topk, nodedb_types::approx::SpaceSaving);
