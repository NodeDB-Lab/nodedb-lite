// SPDX-License-Identifier: Apache-2.0
//! The outbound queue entries of a columnar source commit.
//!
//! A plain, spatial or bitemporal collection queues its net change per
//! commit on the columnar queue: a truncate, then the ended keys, then the
//! written rows. A timeseries-profile collection queues its written rows on
//! the timeseries queue and sends no delete. A collection with no attached
//! queue queues nothing. A sent row never carries the `_ts_system` cell of
//! a bitemporal collection: Origin stamps it.

#[cfg(not(target_arch = "wasm32"))]
use std::collections::{HashMap, HashSet};

#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::Value;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema};

#[cfg(not(target_arch = "wasm32"))]
use super::prepared::ColumnarRowEffect;
#[cfg(not(target_arch = "wasm32"))]
use super::prepared::PreparedColumnarMutation;
use super::state::ColumnarEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::engine::columnar::truncate::CandidateTruncate;
#[cfg(not(target_arch = "wasm32"))]
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::columnar::{ColumnarOutboundPlan, ColumnarTruncate};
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
            let schema = prepared.candidate.mutation.schema();
            let sent = sent_columns(schema, prepared.candidate.is_bitemporal(), None);
            let encoded = match &sent {
                Some(sent) => {
                    plan.inserts = plan
                        .inserts
                        .iter()
                        .map(|row| project_row(row, sent))
                        .collect();
                    zerompk::to_msgpack_vec(&project_schema(schema, sent))
                }
                None => zerompk::to_msgpack_vec(schema),
            };
            plan.schema_bytes = encoded.map_err(|error| LiteError::Serialization {
                detail: format!("encode columnar schema of '{collection}': {error}"),
            })?;
        }
        Ok(vec![queue.prepare_ops(collection, plan).await?])
    }

    /// The timeseries queue entry of `rows`, written to timeseries-profile
    /// collection `collection`. The hidden key column and the `_ts_system`
    /// column of a bitemporal collection stay out.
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
        let (names, sent_rows) =
            match sent_columns(schema, prepared.candidate.is_bitemporal(), private) {
                Some(sent) => (
                    project_schema(schema, &sent)
                        .columns
                        .into_iter()
                        .map(|column| column.name)
                        .collect(),
                    rows.iter().map(|row| project_row(row, &sent)).collect(),
                ),
                None => (
                    schema
                        .columns
                        .iter()
                        .map(|column| column.name.clone())
                        .collect(),
                    rows.to_vec(),
                ),
            };
        Ok(vec![
            queue.prepare_rows(collection, names, sent_rows).await?,
        ])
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

/// The positions of the `schema` columns a row sent to Origin carries, in
/// schema order. `None` means the row carries every column.
///
/// - `_ts_system` of a `bitemporal` collection stays out. Origin stamps it
///   at commit and refuses a sync write that names it.
/// - The `private` storage key column stays out. Origin never declared it.
#[cfg(not(target_arch = "wasm32"))]
fn sent_columns(
    schema: &ColumnarSchema,
    bitemporal: bool,
    private: Option<usize>,
) -> Option<Vec<usize>> {
    let system = schema.ts_system_idx().filter(|_| bitemporal);
    if system.is_none() && private.is_none() {
        return None;
    }
    Some(
        (0..schema.columns.len())
            .filter(|index| Some(*index) != system && Some(*index) != private)
            .collect(),
    )
}

/// The cells of `row` at the `sent` positions.
#[cfg(not(target_arch = "wasm32"))]
fn project_row(row: &[Value], sent: &[usize]) -> Vec<Value> {
    sent.iter()
        .filter_map(|index| row.get(*index).cloned())
        .collect()
}

/// `schema` cut to the columns at the `sent` positions.
#[cfg(not(target_arch = "wasm32"))]
fn project_schema(schema: &ColumnarSchema, sent: &[usize]) -> ColumnarSchema {
    ColumnarSchema {
        columns: sent
            .iter()
            .filter_map(|index| schema.columns.get(*index).cloned())
            .collect(),
        version: schema.version,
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
    truncated: Option<CandidateTruncate>,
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
        truncate: truncated.map(|truncate| ColumnarTruncate {
            erase_history: truncate == CandidateTruncate::Erased,
        }),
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
        let plan = outbound_plan(&[end(1), write(1, 10)], None);
        assert_eq!(plan.deletes, vec![Value::Integer(1)]);
        assert_eq!(plan.inserts, vec![row(1, 10)]);
        assert_eq!(plan.truncate, None);
    }

    #[test]
    fn insert_then_delete_sends_the_delete_alone() {
        let plan = outbound_plan(&[write(1, 10), end(1)], None);
        assert_eq!(plan.deletes, vec![Value::Integer(1)]);
        assert!(plan.inserts.is_empty());
    }

    #[test]
    fn a_moved_update_deletes_the_old_key_and_inserts_the_new_row() {
        let plan = outbound_plan(&[write(1, 10), end(1), write(2, 10)], None);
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
            None,
        );
        assert_eq!(plan.deletes, vec![Value::Integer(1), Value::Integer(2)]);
        assert_eq!(plan.inserts, vec![row(1, 12)]);
    }

    #[test]
    fn repeated_writes_without_an_end_each_send() {
        let plan = outbound_plan(&[write(1, 10), write(1, 11)], None);
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.inserts, vec![row(1, 10), row(1, 11)]);
    }

    #[test]
    fn truncate_then_insert_sends_the_truncate_then_the_row() {
        let plan = outbound_plan(&[write(3, 30)], Some(CandidateTruncate::Closed));
        assert_eq!(
            plan.truncate,
            Some(ColumnarTruncate {
                erase_history: false
            })
        );
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.inserts, vec![row(3, 30)]);
        assert_eq!(plan.entry_count(), 2);
    }

    #[test]
    fn an_erasing_truncate_plans_an_erase() {
        let plan = outbound_plan(&[], Some(CandidateTruncate::Erased));
        assert_eq!(
            plan.truncate,
            Some(ColumnarTruncate {
                erase_history: true
            })
        );
        assert_eq!(plan.entry_count(), 1);
    }

    #[test]
    fn an_empty_commit_plans_nothing() {
        assert!(outbound_plan(&[], None).is_empty());
    }

    fn bitemporal_schema() -> ColumnarSchema {
        use nodedb_types::columnar::{ColumnDef, ColumnType};

        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .expect("schema");
        super::super::reserved_cells::with_audit_columns(schema, true).expect("audit columns")
    }

    #[test]
    fn a_bitemporal_row_sends_no_system_time_cell() {
        use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};

        let schema = bitemporal_schema();
        let sent = sent_columns(&schema, true, None).expect("a projection");
        assert_eq!(sent, vec![1, 2, 3, 4]);
        let names: Vec<String> = project_schema(&schema, &sent)
            .columns
            .into_iter()
            .map(|column| column.name)
            .collect();
        assert_eq!(names, vec![TS_VALID_FROM, TS_VALID_UNTIL, "id", "v"]);
        let stored = vec![
            Value::Integer(42),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(1),
            Value::Integer(10),
        ];
        assert_eq!(project_row(&stored, &sent), stored[1..].to_vec());
    }

    #[test]
    fn a_private_key_and_the_system_time_cell_both_stay_out() {
        let schema = bitemporal_schema();
        assert_eq!(sent_columns(&schema, true, Some(3)), Some(vec![1, 2, 4]));
        assert_eq!(
            sent_columns(&schema, false, Some(3)),
            Some(vec![0, 1, 2, 4])
        );
    }

    #[test]
    fn a_plain_row_sends_every_column() {
        use nodedb_types::columnar::{ColumnDef, ColumnType};

        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .expect("schema");
        assert_eq!(sent_columns(&schema, false, None), None);
    }
}
