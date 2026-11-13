// SPDX-License-Identifier: Apache-2.0
mod lease;
mod memory;
mod participant;
pub(in crate::engine::vector) mod restore;
mod rows;
mod types;
pub(crate) use lease::VectorPreparationLease;
pub(crate) use memory::RetainedVectorMemory;
pub(crate) use participant::PreparedVectorSource;
pub(crate) use types::VectorSourceMutation;

#[cfg(test)]
mod tests;
