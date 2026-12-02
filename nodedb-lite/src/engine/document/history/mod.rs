// SPDX-License-Identifier: Apache-2.0

//! Bitemporal document history with canonical collection and document identities.
//! System-time ordinals use nanoseconds. Valid-time values use milliseconds.

pub mod key;
pub mod ops;
#[cfg(test)]
mod storage_tests;
mod validation;
pub mod value;
pub use validation::validate_storage_keys;
