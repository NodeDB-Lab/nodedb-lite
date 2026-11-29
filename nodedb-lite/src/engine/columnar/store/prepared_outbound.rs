// SPDX-License-Identifier: Apache-2.0
//! The outbound queue entries of a columnar source commit.
//!
//! A plain, spatial or bitemporal collection queues its net change per
//! commit on the columnar queue: a truncate, then the ended keys, then the
//! written rows. A timeseries-profile collection queues its written rows on
//! the timeseries queue and sends no delete. A collection with no attached
//! queue queues nothing.

#[cfg(not(target_arch = "wasm32"))]
use std::collections::{HashMap, HashSet};

#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::Value;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::columnar::ColumnarProfile;

#[cfg(not(target_arch = "wasm32"))]
use super::prepared::ColumnarRowEffect;
use super::prepared::PreparedColumnarMutation;
use super::state::ColumnarEngine;
use crate::engine::columnar::TruncateEnd;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::columnar::ColumnarOutboundPlan;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::durable_queue::PreparedQueueBatch;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// The outbound entries of the commit of `prepared`, for the batch that
    /// commits it.
    ///
    /// `rows` are the rows the commit wrote. Only a timeseries-profile
    /// collection reads them. Every other collection plans from the
    /// candidate's effects and truncate flag. The caller holds the
    /// collection's preparation lease, and this takes the columnar queue
    /// lease after it. A commit that queues nothing takes no queue lease.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn prepare_outbound(
        &self,
        collection: &str,
        prepared: &PreparedColumnarMutation,
        rows: &[Vec<Value>],
    ) -> Result<Vec<PreparedQueueBatch<S>>, LiteError> {
        if matches!(
            prepared.candidate.profile,
            ColumnarProfile::Timeseries { .. }
        ) {
            return self
                .prepare_timeseries_outbound(collection, prepared, rows)
                .await;
        }
        let Some(queue) = &self.outbound else {
            return Ok(Vec::new());
        };
        let mut plan = outbound_plan(prepared.effects(), prepared.truncated);
        if plan.is_empty() {
            return Ok(Vec::new());
        }
        if !plan.inserts.is_empty() {
            plan.schema_bytes = zerompk::to_msgpack_vec(prepared.candidate.mutation.schema())
                .map_err(|error| LiteError::Serialization {
                    detail: format!("encode columnar schema of '{collection}': {error}"),
                })?;
        }
        Ok(vec![queue.prepare_ops(collection, plan).await?])
    }

    /// The timeseries queue entry of `rows`, written to timeseries-profile
    /// collection `collection`. The hidden key column stays out.
    #[cfg(not(target_arch = "wasm32"))]
    async fn prepare_timeseries_outbound(
        &self,
        collection: &str,
        prepared: &PreparedColumnarMutation,
        rows: &[Vec<Value>],
    ) -> Result<Vec<PreparedQueueBatch<S>>, LiteError> {
        let Some(queue) = &self.timeseries_outbound else {
            return Ok(Vec::new());
        };
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let schema = prepared.candidate.mutation.schema();
        let descriptor =
            crate::nodedb::collection::identity::load_descriptor(self.storage.as_ref(), collection)
                .await?;
        let private = descriptor.as_ref().and_then(|descriptor| {
            crate::nodedb::collection::identity::private_storage_index(descriptor, schema)
        });
        let names = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(index, _)| Some(*index) != private)
            .map(|(_, column)| column.name.clone())
            .collect();
        let public_rows = rows
            .iter()
            .map(|row| {
                row.iter()
                    .enumerate()
                    .filter(|(index, _)| Some(*index) != private)
                    .map(|(_, value)| value.clone())
                    .collect()
            })
            .collect();
        Ok(vec![
            queue.prepare_rows(collection, names, public_rows).await?,
        ])
    }

    /// Refuse a truncate the columnar sync wire cannot carry.
    ///
    /// The wire carries a truncate that ends every current row and keeps
    /// history. It carries no history erase. So [`TruncateEnd::Erase`] on a
    /// bitemporal collection fails with `Unsupported` while the columnar
    /// queue is attached. A timeseries-profile collection sends no truncate,
    /// and a collection without history erases nothing more, so both pass.
    pub(in crate::engine::columnar) fn check_truncate_syncs(
        &self,
        collection: &str,
        prepared: &PreparedColumnarMutation,
        end: TruncateEnd,
    ) -> Result<(), LiteError> {
        #[cfg(not(target_arch = "wasm32"))]
        if end == TruncateEnd::Erase
            && self.outbound.is_some()
            && prepared.candidate.is_bitemporal()
            && !matches!(
                prepared.candidate.profile,
                ColumnarProfile::Timeseries { .. }
            )
        {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "TRUNCATE that erases history on columnar collection '{collection}' \
                     with sync attached: the sync wire carries no history erase. \
                     Truncate without erasing history"
                ),
            });
        }
        #[cfg(target_arch = "wasm32")]
        let _ = (collection, prepared, end);
        Ok(())
    }

    /// The removal of every queued columnar entry of `name`, for the batch
    /// that drops the collection. The caller holds the catalog lease and
    /// the collection's preparation lease. This takes the columnar queue
    /// lease after them.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) async fn prepare_outbound_discard(
        &self,
        name: &str,
    ) -> Result<Vec<PreparedQueueBatch<S>>, LiteError> {
        match &self.outbound {
            Some(queue) => Ok(vec![queue.prepare_discard(name).await?]),
            None => Ok(Vec::new()),
        }
    }
}

/// The net change of one commit, from its row `effects` in staging order.
///
/// - The deletes are the keys of every effect that ended a row,
///   deduplicated, in first-seen order.
/// - The inserts are the rows of every write effect after the last end of
///   its key, in staging order.
///
/// The deletes queue before the inserts. So a key ended and written again
/// sends its delete, then its row. A key written and then ended sends its
/// delete alone. A row that moves to another key sends the delete of its
/// old key and the row under its new key.
#[cfg(not(target_arch = "wasm32"))]
pub(super) fn outbound_plan(
    effects: &[ColumnarRowEffect],
    truncated: bool,
) -> ColumnarOutboundPlan {
    let mut last_end: HashMap<&[u8], usize> = HashMap::new();
    let mut seen: HashSet<&[u8]> = HashSet::new();
    let mut deletes = Vec::new();
    for (index, effect) in effects.iter().enumerate() {
        if effect.values.is_none() {
            last_end.insert(&effect.encoded_key, index);
            if seen.insert(&effect.encoded_key) {
                deletes.push(effect.pk.clone());
            }
        }
    }
    let inserts = effects
        .iter()
        .enumerate()
        .filter(|(index, effect)| {
            last_end
                .get(effect.encoded_key.as_slice())
                .is_none_or(|end| end < index)
        })
        .filter_map(|(_, effect)| effect.values.clone())
        .collect();
    ColumnarOutboundPlan {
        truncate: truncated,
        deletes,
        inserts,
        schema_bytes: Vec::new(),
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    fn write(key: i64, v: i64) -> ColumnarRowEffect {
        ColumnarRowEffect {
            ordinal: 0,
            encoded_key: key.to_be_bytes().to_vec(),
            pk: Value::Integer(key),
            values: Some(vec![Value::Integer(key), Value::Integer(v)]),
        }
    }

    fn end(key: i64) -> ColumnarRowEffect {
        ColumnarRowEffect {
            ordinal: 0,
            encoded_key: key.to_be_bytes().to_vec(),
            pk: Value::Integer(key),
            values: None,
        }
    }

    fn row(key: i64, v: i64) -> Vec<Value> {
        vec![Value::Integer(key), Value::Integer(v)]
    }

    #[test]
    fn delete_then_insert_sends_the_delete_then_the_row() {
        let plan = outbound_plan(&[end(1), write(1, 10)], false);
        assert_eq!(plan.deletes, vec![Value::Integer(1)]);
        assert_eq!(plan.inserts, vec![row(1, 10)]);
        assert!(!plan.truncate);
    }

    #[test]
    fn insert_then_delete_sends_the_delete_alone() {
        let plan = outbound_plan(&[write(1, 10), end(1)], false);
        assert_eq!(plan.deletes, vec![Value::Integer(1)]);
        assert!(plan.inserts.is_empty());
    }

    #[test]
    fn a_moved_update_deletes_the_old_key_and_inserts_the_new_row() {
        let plan = outbound_plan(&[write(1, 10), end(1), write(2, 10)], false);
        assert_eq!(plan.deletes, vec![Value::Integer(1)]);
        assert_eq!(plan.inserts, vec![row(2, 10)]);
    }

    #[test]
    fn repeated_ends_dedupe_and_writes_before_the_last_end_drop() {
        let plan = outbound_plan(
            &[
                write(1, 10),
                end(1),
                write(1, 11),
                end(1),
                write(1, 12),
                end(2),
            ],
            false,
        );
        assert_eq!(plan.deletes, vec![Value::Integer(1), Value::Integer(2)]);
        assert_eq!(plan.inserts, vec![row(1, 12)]);
    }

    #[test]
    fn repeated_writes_without_an_end_each_send() {
        let plan = outbound_plan(&[write(1, 10), write(1, 11)], false);
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.inserts, vec![row(1, 10), row(1, 11)]);
    }

    #[test]
    fn truncate_then_insert_sends_the_truncate_then_the_row() {
        let plan = outbound_plan(&[write(3, 30)], true);
        assert!(plan.truncate);
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.inserts, vec![row(3, 30)]);
        assert_eq!(plan.entry_count(), 2);
    }

    #[test]
    fn an_empty_commit_plans_nothing() {
        assert!(outbound_plan(&[], false).is_empty());
    }
}
