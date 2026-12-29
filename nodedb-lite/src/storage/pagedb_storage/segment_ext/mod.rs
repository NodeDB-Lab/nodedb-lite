// SPDX-License-Identifier: Apache-2.0

//! Segment-backed trait impls carried by `PagedbStorage`.

#[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
pub(crate) mod array;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod read;
#[cfg(all(not(target_arch = "wasm32"), feature = "vector"))]
pub(crate) mod vector;
