// SPDX-License-Identifier: Apache-2.0

//! Node label writes outside a transaction block.
//!
//! Node labels live only in the CSR. The flush stores them in the node
//! label checkpoint. A label write takes source admission and the edge gate
//! of its collection, as an edge unit does. It checks its change and applies
//! it through [`PendingPasses`], as a block's label changes do. So a label
//! write never interns a node between an edge unit's check and its apply.

use crate::error::LiteError;
use crate::query::txn::graph::StagedLabels;
use crate::storage::engine::StorageEngine;

use super::handles::EdgeUnitHandles;
use super::pending::PendingPasses;

/// Apply the node label change `change` to the live CSR.
pub(crate) async fn write_node_labels<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    change: StagedLabels,
) -> Result<(), LiteError> {
    if handles.permit.is_some() {
        return write_admitted(handles, change).await;
    }
    let guard = handles.admission.admit_mutation().await?;
    let handles = EdgeUnitHandles {
        permit: Some(guard.permit()),
        ..handles
    };
    let result = write_admitted(handles, change).await;
    guard.finish(result)
}

async fn write_admitted<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    change: StagedLabels,
) -> Result<(), LiteError> {
    handles
        .admission
        .commits
        .check_writable("node label write")?;
    let gates = handles.gates.lock_all(&[change.collection.as_str()]).await;
    let mut steps = PendingPasses::new(
        handles.csr.clone(),
        handles.admission.clone(),
        gates,
        handles.graph_memory(),
    );
    steps.stage_labels(vec![change]);
    steps.check()?;
    steps.apply_now()
}
