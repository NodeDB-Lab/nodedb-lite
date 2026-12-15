// SPDX-License-Identifier: Apache-2.0

//! Node label writes outside a transaction block.
//!
//! A label write takes source admission and the edge gate of its
//! collection, as an edge unit does. It stages its change through
//! [`PendingPasses`], as a block's label changes do, and commits the label
//! source rows of the changed node in one source batch. The live CSR takes
//! the change once the batch commits, under the same gate. So a label
//! write never interns a node between an edge unit's check and its apply.

use std::sync::Arc;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::txn::graph::StagedLabels;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

use super::handles::EdgeUnitHandles;
use super::pending::PendingPasses;

/// Commit the node label change `change` and apply it to the live CSR.
///
/// The batch is durable before the CSR changes. A CSR refusal after the
/// commit fences source commits until the database reopens.
pub(crate) async fn write_node_labels<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    change: StagedLabels,
) -> Result<(), LiteError> {
    if let Some(permit) = handles.permit {
        return write_admitted(handles, permit, change).await;
    }
    let guard = handles.admission.admit_mutation().await?;
    let handles = EdgeUnitHandles {
        permit: Some(guard.permit()),
        ..handles
    };
    let result = write_admitted(handles, guard.permit(), change).await;
    guard.finish(result)
}

/// Commit `change` under `permit`. The commit task holds the admission until the batch resolves.
async fn write_admitted<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    permit: &TextMutationPermit,
    change: StagedLabels,
) -> Result<(), LiteError> {
    handles
        .admission
        .commits
        .check_writable("node label write")?;
    let gates = handles.gates.lock_all(&[change.collection.as_str()]).await;
    let mut steps = PendingPasses::new(
        handles.csr.clone(),
        handles.csr_published.clone(),
        handles.csr_state.clone(),
        handles.admission.clone(),
        gates,
        handles.graph_memory(),
    );
    let writes = steps
        .stage_labels(handles.storage.as_ref(), vec![change])
        .await?;
    steps.check()?;
    // The source rows commit first. The publication applies the change.
    OwnedPreparedSource {
        storage: Arc::clone(handles.storage),
        registry: Arc::clone(&handles.admission.commits),
        writes,
        publication: steps,
        #[cfg(not(target_arch = "wasm32"))]
        queues: Vec::new(),
        guards: Vec::new(),
    }
    .execute_admitted(permit)
    .await
}
