// SPDX-License-Identifier: Apache-2.0
//! Retain exclusive vector preparation through all source publications.
use crate::{engine::vector::VectorState, error::LiteError, storage::engine::StorageEngine};
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

#[derive(Clone)]
pub(crate) struct VectorPreparationLease {
    owner: Arc<tokio::sync::Mutex<()>>,
    _guard: Arc<OwnedMutexGuard<()>>,
}
impl<S: StorageEngine> VectorState<S> {
    pub(crate) async fn prepare_source_lease(&self) -> VectorPreparationLease {
        let owner = self.preparation.clone();
        let guard = owner.clone().lock_owned().await;
        VectorPreparationLease {
            owner,
            _guard: Arc::new(guard),
        }
    }
}
impl VectorPreparationLease {
    pub(super) fn check<S: StorageEngine>(&self, state: &VectorState<S>) -> Result<(), LiteError> {
        if !Arc::ptr_eq(&self.owner, &state.preparation) {
            return Err(LiteError::BadRequest {
                detail: "vector preparation lease belongs to another engine; acquire this engine's lease".into(),
            });
        }
        Ok(())
    }
}
