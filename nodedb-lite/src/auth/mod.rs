// SPDX-License-Identifier: Apache-2.0

//! Local offline-first authentication context and row-level security policies.

#[cfg(not(target_arch = "wasm32"))]
mod base64url;
mod compile;
pub mod context;
#[cfg(not(target_arch = "wasm32"))]
pub mod jwks;
mod lexer;
pub mod policy;
mod value_cmp;

pub use compile::compile_predicate;
pub use context::{AuthContext, AuthContextSlot};
#[cfg(not(target_arch = "wasm32"))]
pub use jwks::OfflineJwksVerifier;
pub use policy::{RlsOp, RlsPolicy, RlsPolicyRegistry};

#[cfg(all(test, not(target_arch = "wasm32")))]
mod jwks_tests;
#[cfg(test)]
mod tests;
