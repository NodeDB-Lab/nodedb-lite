// SPDX-License-Identifier: Apache-2.0
//! Vector queue preparation from exact source outcomes.

use crate::error::LiteError;
use crate::nodedb::SyncGate;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::sync::outbound::vector::{
    PendingVectorDelete, PendingVectorInsert, PendingVectorOperation, PreparedVectorBatch,
};
use nodedb_types::Value;
use std::sync::Arc;

/// The outbound queue batch of a vector-primary statement's changed `rows`.
/// `None` when no queue runs or `gate` admits no row.
pub(crate) async fn prepare<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    field: &str,
    rows: Vec<(String, Option<Vec<f32>>, Value)>,
    gate: Option<Arc<dyn SyncGate>>,
) -> Result<Option<PreparedVectorBatch>, LiteError> {
    let Some(queue) = &engine.vector_outbound else {
        return Ok(None);
    };
    let mut operations = Vec::new();
    for (id, vector, row) in rows {
        let Value::Object(fields) = row else {
            return Err(LiteError::Corrupted {
                detail: "vector queue source is not an object".into(),
            });
        };
        if gate
            .as_ref()
            .is_some_and(|gate| !gate.should_sync(collection, &fields))
        {
            continue;
        }
        operations.push(match vector {
            Some(vector) => PendingVectorOperation::Insert {
                key: Vec::new(),
                entry: PendingVectorInsert {
                    batch_id: 0,
                    collection: collection.into(),
                    id,
                    dim: vector.len(),
                    vector,
                    field_name: field.into(),
                    seq: 0,
                },
            },
            None => PendingVectorOperation::Delete {
                key: Vec::new(),
                entry: PendingVectorDelete {
                    batch_id: 0,
                    collection: collection.into(),
                    id,
                    field_name: field.into(),
                    seq: 0,
                },
            },
        });
    }
    if operations.is_empty() {
        Ok(None)
    } else {
        queue.prepare_entries(operations).await.map(Some)
    }
}
