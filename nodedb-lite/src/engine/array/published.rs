// SPDX-License-Identifier: Apache-2.0

//! Immutable CoW snapshots and read routing for Lite array states.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_array::schema::ArraySchema;

use crate::engine::array::engine::{ArrayEngineState, ArrayState};
use crate::error::LiteError;
use crate::storage::pinned_read::PinnedRead;

/// Immutable directory of published per-array runtime states for snapshot reads.
#[derive(Default)]
pub(crate) struct ArrayPublished {
    arrays: HashMap<String, Arc<ArrayState>>,
}

impl ArrayPublished {
    /// Capture an immutable view over `arrays`.
    pub(crate) fn from_map(arrays: &HashMap<String, Arc<ArrayState>>) -> Self {
        Self {
            arrays: arrays.clone(),
        }
    }

    /// Look up one array's frozen `Arc<ArrayState>`.
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<ArrayState>> {
        self.arrays.get(name)
    }

    /// Whether `name` exists in this published view.
    pub(crate) fn contains_key(&self, name: &str) -> bool {
        self.arrays.contains_key(name)
    }

    /// Detach `name` before an unpinned CoW mutation.
    pub(crate) fn remove(&mut self, name: &str) {
        self.arrays.remove(name);
    }

    /// All published arrays, keyed by name.
    pub(crate) fn arrays(&self) -> &HashMap<String, Arc<ArrayState>> {
        &self.arrays
    }

    /// Collect all array schemas in this published view.
    pub(crate) fn schemas(&self) -> HashMap<String, ArraySchema> {
        self.arrays
            .iter()
            .map(|(name, state)| (name.clone(), state.schema.clone()))
            .collect()
    }
}

/// Resolve one array's `Arc<ArrayState>` for reading.
///
/// Inside a snapshot scope, checks `pin.check_collection(name)` and reads
/// from `pin.array()` without locking `array_state`. Outside a scope (or when
/// the pin carries no wired `ArrayPublished`), clones `Arc<ArrayState>` and
/// drops the lock immediately.
pub(crate) async fn array_state_for_read(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
    name: &str,
) -> Result<Option<Arc<ArrayState>>, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    if let Some(pin) = scoped.as_deref() {
        pin.check_collection(name)?;
        if let Some(published) = pin.array() {
            return Ok(published.get(name).cloned());
        }
    }
    let guard = array_state.lock().await;
    Ok(guard.arrays.get(name).cloned())
}

/// Check array existence for reading or DDL dispatch without retaining the lock.
pub(crate) async fn array_exists_for_read(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
    name: &str,
) -> Result<bool, LiteError> {
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
        pin.check_collection(name)?;
        if let Some(published) = pin.array() {
            return Ok(published.contains_key(name));
        }
    }
    let guard = array_state.lock().await;
    Ok(guard.arrays.contains_key(name))
}

/// Resolve all published array states for catalog/inspection queries.
pub(crate) async fn arrays_view(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
) -> Result<HashMap<String, Arc<ArrayState>>, LiteError> {
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
        pin.check_active()?;
        if let Some(published) = pin.array() {
            return Ok(published.arrays().clone());
        }
    }
    let guard = array_state.lock().await;
    Ok(guard.arrays.clone())
}

/// Synchronously resolve one array when `pin` holds `ArrayPublished`.
///
/// Returns `Ok(None)` when unpinned or when `pin` carries no `ArrayPublished`,
/// and `Ok(Some(opt))` when `pin.array()` answered authoritatively.
pub(crate) fn array_state_from_pin(
    pin: Option<&PinnedRead>,
    name: &str,
) -> Result<Option<Option<Arc<ArrayState>>>, LiteError> {
    let Some(pin) = pin else {
        return Ok(None);
    };
    pin.check_collection(name)?;
    Ok(pin.array().map(|published| published.get(name).cloned()))
}
