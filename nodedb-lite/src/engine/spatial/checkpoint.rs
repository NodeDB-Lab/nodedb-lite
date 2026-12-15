// SPDX-License-Identifier: Apache-2.0

//! Atomic spatial checkpoint publication and strict read-only restoration.

#[path = "checkpoint_restore.rs"]
mod restore;
#[path = "checkpoint_write.rs"]
mod write;

pub(super) use restore::validate_mappings;
pub(crate) use restore::{RestoredSpatial, restore_spatial};
#[cfg(test)]
pub(crate) use write::flush_spatial;
pub(crate) use write::flush_spatial_selective;

#[cfg(test)]
#[path = "checkpoint_tests.rs"]
mod tests;
