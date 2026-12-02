// SPDX-License-Identifier: Apache-2.0

mod apply;
mod cache;
mod generated;
mod infer;
mod rules;
pub(crate) mod typeguard;

pub(crate) use apply::{FieldScope, PreparedFields, apply_field_rules, apply_field_rules_ref};
pub(crate) use cache::FieldRulesCache;
pub(in crate::query::document_ops) use cache::read_meta;
pub(crate) use infer::{attach_inferred_meta, new_inferred_names};
pub(crate) use rules::SchemalessFieldRules;
