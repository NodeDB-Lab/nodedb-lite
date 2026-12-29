// SPDX-License-Identifier: Apache-2.0

mod apply;
#[cfg(feature = "sql")]
mod cache;
#[cfg(feature = "sql")]
mod generated;
#[cfg(feature = "sql")]
mod infer;
#[cfg(feature = "sql")]
mod rules;
#[cfg(feature = "sql")]
pub(crate) mod typeguard;

pub(crate) use apply::PreparedFields;
#[cfg(feature = "sql")]
pub(crate) use apply::{FieldScope, apply_field_rules, apply_field_rules_ref};
#[cfg(feature = "sql")]
pub(crate) use cache::FieldRulesCache;
#[cfg(feature = "sql")]
pub(in crate::query::document_ops) use cache::read_meta;
#[cfg(feature = "sql")]
pub(crate) use infer::{attach_inferred_meta, new_inferred_names};
#[cfg(feature = "sql")]
pub(crate) use rules::SchemalessFieldRules;
