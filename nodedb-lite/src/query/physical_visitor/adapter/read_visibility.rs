// SPDX-License-Identifier: Apache-2.0
//! Read witnesses span materialization across independently published engines.

use super::visitor::LitePhysicalFut;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

pub(super) fn read_operation<'a, S: StorageEngine>(
    engine: &'a LiteQueryEngine<S>,
    read: bool,
    operation: impl FnOnce() -> Result<LitePhysicalFut<'a>, LiteError>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let witness = if read {
        engine.fts_state.commits.scoped_read_witness()?
    } else {
        None
    };
    let future = operation()?;
    Ok(Box::pin(async move {
        let result = future.await;
        engine.fts_state.commits.check_scoped_witness(witness)?;
        result
    }))
}
