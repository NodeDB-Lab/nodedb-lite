// SPDX-License-Identifier: Apache-2.0
//! Conversion between document, strict, and columnar storage.

mod columnar;
mod document_target;
mod retire;
mod schema;
mod source;
mod targets;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod test_support;

pub(in crate::query::ddl) use retire::Landing;
pub(in crate::query) use schema::default_convert_schema;
