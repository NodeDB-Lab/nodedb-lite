// SPDX-License-Identifier: Apache-2.0

//! The compiled field rules of one schemaless document collection.
//!
//! A declared integer, float or decimal column re-types every value a write
//! stores under it, by the rule a strict column applies. Every other
//! declared type is stored as given. A `GENERATED ALWAYS AS` column is
//! computed on every write, and a write that supplies one is refused. The
//! rules leave out the primary key:
//! a row is keyed on its key literal as written, and a lookup renders its
//! own literal the same way. A vector-primary collection stores vector
//! sidecars, not field maps, and keeps no rule. A CRDT collection stores
//! the state its replicas converge on. A local refusal there splits the
//! replicas, so it keeps no declared rule either.

use std::collections::HashSet;

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_sql::types::ColumnInfo;
use nodedb_types::collection_config::PrimaryEngine;
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::error::LiteError;
use crate::nodedb::CollectionMeta;
use crate::query::catalog_columns::{DOCUMENT_KEY, declared_column_info, declares_key};
use crate::query::generated_columns::{GeneratedColumn, GeneratedColumns};

use super::typeguard::{CompiledTypeGuard, compile_type_guards};

/// One declared column a write re-types, with the column metadata the
/// shared coercion reads.
#[derive(Debug, Clone)]
pub(super) struct DeclaredField {
    pub(super) column: DeclaredColumn,
    pub(super) info: ColumnInfo,
}

/// Parsed `descriptor_json` and collection classification shared by rule
/// compilation and schema inference.
pub(super) struct ParsedDescriptor {
    pub(super) descriptor: Option<CollectionDescriptor>,
    pub(super) schemaless: bool,
    pub(super) vector_primary: bool,
}

impl ParsedDescriptor {
    pub(super) fn parse(collection: &str, meta: &CollectionMeta) -> Result<Self, LiteError> {
        let descriptor = meta
            .descriptor_json
            .as_deref()
            .map(|json| {
                sonic_rs::from_str::<CollectionDescriptor>(json).map_err(|error| {
                    LiteError::Corrupted {
                        detail: format!(
                            "collection descriptor for '{collection}' is invalid: {error}"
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
        let vector_primary = descriptor.as_ref().is_some_and(|descriptor| {
            matches!(descriptor.primary, PrimaryEngine::Vector)
                || descriptor.vector_primary.is_some()
        });
        Ok(Self {
            descriptor,
            schemaless,
            vector_primary,
        })
    }

    /// Declared single-column primary key, or [`DOCUMENT_KEY`] when none.
    pub(super) fn primary_key<'a>(&'a self, fields: &'a [(String, String)]) -> &'a str {
        match self
            .descriptor
            .as_ref()
            .map(|d| d.declared_primary_key.as_slice())
        {
            Some([key]) => key.as_str(),
            _ => crate::query::catalog_columns::declared_schemaless_key(fields)
                .unwrap_or(DOCUMENT_KEY),
        }
    }
}

/// The rules every write to one schemaless collection meets.
#[derive(Debug, Clone, Default)]
pub(crate) struct SchemalessFieldRules {
    /// The collection the rules belong to.
    pub(super) collection: String,
    /// The declared numeric columns, the primary key left out.
    pub(super) declared: Vec<DeclaredField>,
    /// The `GENERATED ALWAYS AS` columns, the primary key left out.
    pub(super) generated: GeneratedColumns,
    /// The typeguard field rules for this collection.
    pub(super) type_guards: Vec<CompiledTypeGuard>,
    /// Whether the collection is declared `WITH (crdt=true)`.
    pub(super) crdt: bool,
    /// The collection's primary key field (`"id"` unless declared otherwise).
    pub(super) primary_key: String,
    /// Field names already present in metadata plus `"id"` and declared PK.
    pub(super) known_fields: HashSet<String>,
    /// True for schemaless collections that are not vector-primary.
    pub(super) schemaless_inferable: bool,
}

impl SchemalessFieldRules {
    /// The rules of a collection that declares no column and infers nothing.
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// Rules for an implicit schemaless collection with no persisted metadata yet.
    pub(crate) fn implicit(collection: &str) -> Self {
        let mut known_fields = HashSet::new();
        known_fields.insert(DOCUMENT_KEY.to_string());
        Self {
            collection: collection.to_owned(),
            declared: Vec::new(),
            generated: GeneratedColumns::default(),
            type_guards: Vec::new(),
            crdt: false,
            primary_key: DOCUMENT_KEY.to_string(),
            known_fields,
            schemaless_inferable: true,
        }
    }

    /// The rules `meta` declares. `None` is a collection with no metadata,
    /// which declares no column.
    pub(crate) fn compile(meta: Option<&CollectionMeta>) -> Result<Self, LiteError> {
        let Some(meta) = meta else {
            return Ok(Self::empty());
        };
        let parsed = ParsedDescriptor::parse(&meta.name, meta)?;
        if !parsed.schemaless {
            return Ok(Self::empty());
        }
        let crdt = meta.crdt || parsed.descriptor.as_ref().is_some_and(|d| d.crdt);
        let vector_primary = parsed.vector_primary;
        let type_guards = if vector_primary {
            Vec::new()
        } else {
            compile_type_guards(&meta.type_guards)?
        };
        // A schemaless collection declares at most one key column.
        let primary_key = parsed.primary_key(&meta.fields);
        let mut known_fields: HashSet<String> =
            meta.fields.iter().map(|(name, _)| name.clone()).collect();
        known_fields.insert(DOCUMENT_KEY.to_string());
        known_fields.insert(primary_key.to_string());
        let schemaless_inferable = !vector_primary;
        if crdt || vector_primary {
            return Ok(Self {
                collection: meta.name.clone(),
                declared: Vec::new(),
                generated: GeneratedColumns::default(),
                type_guards,
                crdt,
                primary_key: primary_key.to_string(),
                known_fields,
                schemaless_inferable,
            });
        }
        let columns: Vec<_> = meta
            .fields
            .iter()
            .filter(|(name, type_text)| {
                !name.eq_ignore_ascii_case(primary_key) && !declares_key(type_text)
            })
            .collect();
        let declared = columns
            .iter()
            .filter_map(|(name, type_text)| {
                DeclaredColumn::from_declared(name, type_text).map(|column| DeclaredField {
                    column,
                    info: declared_column_info(name, type_text),
                })
            })
            .collect();
        let mut generated = Vec::new();
        for (name, type_text) in &columns {
            if let Some(column) = GeneratedColumn::from_type_text(name, type_text)? {
                generated.push(column);
            }
        }
        Ok(Self {
            collection: meta.name.clone(),
            declared,
            generated: GeneratedColumns::order(generated)?,
            type_guards,
            crdt,
            primary_key: primary_key.to_string(),
            known_fields,
            schemaless_inferable,
        })
    }

    /// Whether no rule changes a write.
    pub(crate) fn is_empty(&self) -> bool {
        self.declared.is_empty() && self.generated.is_empty() && self.type_guards.is_empty()
    }

    /// Whether the collection declares a generated column. A write that
    /// merges onto a stored row then reads that row.
    pub(crate) fn has_generated(&self) -> bool {
        !self.generated.is_empty()
    }

    /// Whether the collection declares any typeguard.
    pub(crate) fn has_type_guards(&self) -> bool {
        !self.type_guards.is_empty()
    }

    /// Whether the collection is declared `WITH (crdt=true)`.
    pub(crate) fn crdt(&self) -> bool {
        self.crdt
    }

    /// Whether local writes infer absent fields as `'any'`.
    pub(crate) fn schemaless_inferable(&self) -> bool {
        self.schemaless_inferable
    }

    /// The collection's primary key field name.
    pub(crate) fn primary_key(&self) -> &str {
        &self.primary_key
    }

    /// Field names already declared or inferred on the collection.
    pub(crate) fn known_fields(&self) -> &HashSet<String> {
        &self.known_fields
    }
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
            descriptor_version: 1,
            type_guards: Vec::new(),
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
        assert_eq!(rules.primary_key(), "k");
        assert_eq!(names(&rules), ["n"]);
    }

    /// Generated columns compile in dependency order, and a cycle refuses
    /// the compile.
    #[test]
    fn generated_columns_compile_in_dependency_order() {
        let rules = SchemalessFieldRules::compile(Some(&meta(&[
            ("id", "TEXT PRIMARY KEY"),
            ("quad", "INT GENERATED ALWAYS AS (twice * 2)"),
            ("twice", "INT GENERATED ALWAYS AS (n * 2)"),
            ("n", "INT"),
        ])))
        .expect("compile");
        assert!(rules.has_generated());
        assert!(rules.generated.contains("twice"));
        assert!(rules.generated.contains("quad"));
        assert!(!rules.generated.contains("n"));
        assert_eq!(names(&rules), ["quad", "twice", "n"]);

        let error = SchemalessFieldRules::compile(Some(&meta(&[
            ("a", "INT GENERATED ALWAYS AS (b + 1)"),
            ("b", "INT GENERATED ALWAYS AS (a + 1)"),
        ])))
        .expect_err("cycle");
        assert!(matches!(error, LiteError::BadRequest { .. }), "{error:?}");
    }

    /// A CRDT collection keeps no declared rule while remaining inferable.
    /// Vector-primary, missing metadata, and other engines do not infer.
    #[test]
    fn crdt_and_other_collections_carry_no_rule() {
        let mut crdt = meta(&[("n", "INT")]);
        crdt.crdt = true;
        let rules = SchemalessFieldRules::compile(Some(&crdt)).expect("compile");
        assert!(rules.is_empty());
        assert!(rules.crdt());
        assert!(rules.schemaless_inferable());
        assert!(rules.known_fields().contains("n"));
        assert!(rules.known_fields().contains("id"));

        let none_rules = SchemalessFieldRules::compile(None).expect("compile");
        assert!(none_rules.is_empty());
        assert!(!none_rules.schemaless_inferable());

        let mut kv = meta(&[("n", "INT")]);
        kv.collection_type = "kv".into();
        let kv_rules = SchemalessFieldRules::compile(Some(&kv)).expect("compile");
        assert!(kv_rules.is_empty());
        assert!(!kv_rules.schemaless_inferable());

        let vp_desc = CollectionDescriptor {
            tenant_id: 1,
            database_id: nodedb_types::id::DatabaseId::DEFAULT,
            name: "vp".into(),
            collection_type: nodedb_types::collection::CollectionType::document(),
            bitemporal: false,
            crdt: false,
            fields: vec![("id".into(), "string".into())],
            primary: PrimaryEngine::Vector,
            vector_primary: None,
            partition_strategy: nodedb_types::collection_config::PartitionStrategy::default(),
            declared_primary_key: vec!["id".into()],
            descriptor_version: 1,
            added_columns: Vec::new(),
        };
        let mut vp = meta(&[("id", "string")]);
        vp.descriptor_json = Some(sonic_rs::to_string(&vp_desc).expect("descriptor json"));
        let vp_rules = SchemalessFieldRules::compile(Some(&vp)).expect("compile");
        assert!(!vp_rules.schemaless_inferable());
    }

    /// A collection with no declared column keeps no rule.
    #[test]
    fn an_undeclared_collection_carries_no_rule() {
        let rules = SchemalessFieldRules::compile(Some(&meta(&[]))).expect("compile");
        assert!(rules.is_empty());
    }
}
