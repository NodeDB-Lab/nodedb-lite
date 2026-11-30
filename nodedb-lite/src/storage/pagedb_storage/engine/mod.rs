// SPDX-License-Identifier: Apache-2.0

//! `StorageEngine` implementations, one per target family.

mod counts;
mod key_scans;
mod pinned;
mod reader;
mod rows;
mod scans;

#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod native;
#[cfg(target_arch = "wasm32")]
pub(crate) mod wasm;

#[cfg(not(target_arch = "wasm32"))]
pub(crate) use reader::ReadSlot;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use rows::apply_write_ops;
