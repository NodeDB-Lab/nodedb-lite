// SPDX-License-Identifier: Apache-2.0

//! The compiled field rules of one schemaless document collection.
//!
//! A declared integer, float or decimal column re-types every value a write
//! stores under it, by the rule a strict column applies. Every other
//! declared type is stored as given. The rules leave out the primary key:
//! a row is keyed on its key literal as written, and a lookup renders its
//! own literal the same way. A vector-primary collection stores vector
//! sidecars, not field maps, and keeps no rule. A CRDT collection stores
//! the state its replicas converge on. A local refusal there splits the
//! replicas, so it keeps no declared rule either.

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_sql::types::ColumnInfo;
use nodedb_types::collection_config::PrimaryEngine;
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::error::LiteError;
use crate::nodedb::CollectionMeta;
use crate::query::catalog_columns::{DOCUMENT_KEY, declared_column_info};

/// One declared column a write re-types, with the column metadata the
/// shared coercion reads.
#[derive(Debug, Clone)]
pub(super) struct DeclaredField {
    pub(super) column: DeclaredColumn,
    pub(super) info: ColumnInfo,
}

/// The rules every write to one schemaless collection meets.
#[derive(Debug, Clone, Default)]
pub(crate) struct SchemalessFieldRules {
    /// The declared numeric columns, the primary key left out.
    pub(super) declared: Vec<DeclaredField>,
    /// Whether the collection is declared `WITH (crdt=true)`.
    pub(super) crdt: bool,
}

impl SchemalessFieldRules {
    /// The rules of a collection that declares no column.
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// The rules `meta` declares. `None` is a collection with no metadata,
    /// which declares no column.
    pub(crate) fn compile(meta: Option<&CollectionMeta>) -> Result<Self, LiteError> {
        let Some(meta) = meta else {
            return Ok(Self::empty());
        };
        let descriptor = meta
            .descriptor_json
            .as_deref()
            .map(|json| {
                sonic_rs::from_str::<CollectionDescriptor>(json).map_err(|error| {
                    LiteError::Corrupted {
                        detail: format!(
                            "collection descriptor for '{}' is invalid: {error}",
                            meta.name
                        ),
                    }
                })
            })
            .transpose()?;
        let schemaless = match &descriptor {
            Some(descriptor) => descriptor.collection_type.is_schemaless(),
            None => matches!(
                meta.collection_type.as_str(),
                "document" | "document_schemaless"
            ),
        };
        if !schemaless {
            return Ok(Self::empty());
        }
        let crdt = meta.crdt || descriptor.as_ref().is_some_and(|d| d.crdt);
        let vector_primary = descriptor.as_ref().is_some_and(|descriptor| {
            matches!(descriptor.primary, PrimaryEngine::Vector)
                || descriptor.vector_primary.is_some()
        });
        if crdt || vector_primary {
            return Ok(Self {
                declared: Vec::new(),
                crdt,
            });
        }
        // A schemaless collection declares at most one key column.
        let primary_key = match descriptor
            .as_ref()
            .map(|d| d.declared_primary_key.as_slice())
        {
            Some([key]) => key.as_str(),
            _ => DOCUMENT_KEY,
        };
        let declared = meta
            .fields
            .iter()
            .filter(|(name, type_text)| {
                !name.eq_ignore_ascii_case(primary_key) && !declares_key(type_text)
            })
            .filter_map(|(name, type_text)| {
                DeclaredColumn::from_declared(name, type_text).map(|column| DeclaredField {
                    column,
                    info: declared_column_info(name, type_text),
                })
            })
            .collect();
        Ok(Self { declared, crdt })
    }

    /// Whether no rule changes a write.
    pub(crate) fn is_empty(&self) -> bool {
        self.declared.is_empty()
    }

    /// Whether the collection is declared `WITH (crdt=true)`.
    pub(crate) fn crdt(&self) -> bool {
        self.crdt
    }
}

/// Whether `type_text` declares its column the primary key.
fn declares_key(type_text: &str) -> bool {
    nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_text).1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(fields: &[(&str, &str)]) -> CollectionMeta {
        CollectionMeta {
            name: "c".into(),
            collection_type: "document".into(),
            created_at_ms: 0,
            fields: fields
                .iter()
                .map(|(name, type_text)| (name.to_string(), type_text.to_string()))
                .collect(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
        }
    }

    fn names(rules: &SchemalessFieldRules) -> Vec<&str> {
        rules
            .declared
            .iter()
            .map(|field| field.column.name.as_str())
            .collect()
    }

    /// Only the declared integer, float and decimal columns carry a rule, and
    /// the key is left out.
    #[test]
    fn numeric_columns_carry_a_rule() {
        let rules = SchemalessFieldRules::compile(Some(&meta(&[
            ("id", "TEXT PRIMARY KEY"),
            ("n", "SMALLINT"),
            ("r", "REAL"),
            ("d", "DECIMAL(10,2)"),
            ("t", "TEXT"),
            ("at", "TIMESTAMP"),
            ("v", "any"),
        ])))
        .expect("compile");
        assert_eq!(names(&rules), ["n", "r", "d"]);
        assert!(!rules.is_empty());
        assert!(!rules.crdt());
        assert!(
            rules
                .declared
                .iter()
                .all(|field| !field.info.is_primary_key)
        );
    }

    /// A column declared the primary key under another name keeps no rule.
    #[test]
    fn a_declared_key_carries_no_rule() {
        let rules =
            SchemalessFieldRules::compile(Some(&meta(&[("k", "INT PRIMARY KEY"), ("n", "INT")])))
                .expect("compile");
        assert_eq!(names(&rules), ["n"]);
    }

    /// A CRDT collection keeps no declared rule. A collection with no
    /// metadata, or of another engine, keeps none.
    #[test]
    fn crdt_and_other_collections_carry_no_rule() {
        let mut crdt = meta(&[("n", "INT")]);
        crdt.crdt = true;
        let rules = SchemalessFieldRules::compile(Some(&crdt)).expect("compile");
        assert!(rules.is_empty());
        assert!(rules.crdt());

        assert!(
            SchemalessFieldRules::compile(None)
                .expect("compile")
                .is_empty()
        );

        let mut kv = meta(&[("n", "INT")]);
        kv.collection_type = "kv".into();
        assert!(
            SchemalessFieldRules::compile(Some(&kv))
                .expect("compile")
                .is_empty()
        );
    }

    /// A collection with no declared column keeps no rule.
    #[test]
    fn an_undeclared_collection_carries_no_rule() {
        let rules = SchemalessFieldRules::compile(Some(&meta(&[]))).expect("compile");
        assert!(rules.is_empty());
    }
}
