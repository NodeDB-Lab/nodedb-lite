// SPDX-License-Identifier: Apache-2.0

//! Local offline-first authentication context and row-level security policies.

mod compile;
pub mod context;
mod lexer;
pub mod policy;
mod value_cmp;

pub use compile::compile_predicate;
pub use context::{AuthContext, AuthContextSlot};
pub use policy::{RlsOp, RlsPolicy, RlsPolicyRegistry};

#[cfg(test)]
mod tests;
