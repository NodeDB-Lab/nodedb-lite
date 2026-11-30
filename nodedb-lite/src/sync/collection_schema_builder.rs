//! Build an outbound [`CollectionDescriptor`] from a locally persisted
//! [`CollectionMeta`], for the `CollectionSchema` (opcode `0x13`) announce
//! emitted before a collection's first CRDT delta in a sync session.
//!
//! Mirrors Origin's announce semantics
//! (`control/server/sync/session_handler/announce.rs`): a lossless
//! `descriptor_json` (set on collections materialized from a prior inbound
//! sync announcement) is preferred verbatim; otherwise the descriptor is
//! synthesized from the locally-known collection type. Strict-document
//! collections without a stored descriptor cannot be losslessly
//! reconstructed from `CollectionMeta`'s string-typed fields (`FromStr` on
//! `CollectionType` returns an empty placeholder schema for
//! `"document_strict"`) and are skipped with a warning.

use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
use nodedb_types::id::DatabaseId;
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::nodedb::collection::CollectionMeta;

/// Build a `CollectionDescriptor` from persisted collection metadata.
///
/// A stored `descriptor_json` is returned verbatim and keeps its stored
/// tenant. A synthesized descriptor carries `tenant_id`.
///
/// Returns `None` (with a `tracing::warn!`) when the descriptor cannot be
/// reconstructed losslessly — the caller must skip announcing the
/// collection this tick rather than emit an incorrect/empty schema.
pub(crate) fn descriptor_from_meta(
    meta: &CollectionMeta,
    tenant_id: u64,
) -> Option<CollectionDescriptor> {
    if let Some(json) = &meta.descriptor_json {
        match sonic_rs::from_str::<CollectionDescriptor>(json) {
            Ok(descriptor) => return Some(descriptor),
            Err(e) => {
                tracing::warn!(
                    collection = %meta.name,
                    error = %e,
                    "descriptor_json present but failed to deserialize; falling back to synthesis"
                );
            }
        }
    }

    let collection_type = synthesize_collection_type(meta)?;
    let primary = if collection_type.is_kv() {
        PrimaryEngine::KeyValue
    } else {
        PrimaryEngine::Document
    };
    let partition_strategy = PartitionStrategy::default_for_collection_type(&collection_type);
    let declared_primary_key = synthesized_declared_key(&collection_type, &meta.fields);

    Some(CollectionDescriptor {
        // The announced descriptor carries the session's tenant: Origin
        // refuses a descriptor whose tenant differs from the JWT tenant.
        // Lite is single-database. Deltas apply under `DatabaseId::DEFAULT`
        // (0), so registering the collection under any other database would
        // make it invisible to queries.
        tenant_id,
        database_id: DatabaseId::DEFAULT,
        name: meta.name.clone(),
        collection_type,
        bitemporal: meta.bitemporal,
        crdt: meta.crdt,
        fields: meta.fields.clone(),
        primary,
        vector_primary: None,
        partition_strategy,
        declared_primary_key,
        descriptor_version: meta.descriptor_version.max(1),
        added_columns: Vec::new(),
    })
}

/// The declared key columns a synthesized `collection_type` carries, in
/// schema order.
///
/// A schemaless collection names its declared `PRIMARY KEY` column, or none
/// when no key is declared. A key-value schema names its key columns. A
/// columnar-family tag carries no column schema, so it declares none.
fn synthesized_declared_key(
    collection_type: &CollectionType,
    fields: &[(String, String)],
) -> Vec<String> {
    match collection_type {
        CollectionType::Document(nodedb_types::columnar::DocumentMode::Schemaless) => {
            crate::query::catalog_columns::declared_schemaless_key(fields)
                .map(|key| vec![key.to_string()])
                .unwrap_or_default()
        }
        CollectionType::KeyValue(config) => config
            .schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .map(|column| column.name.clone())
            .collect(),
        _ => Vec::new(),
    }
}

/// Synthesize a `CollectionType` from `meta.collection_type` when no
/// `descriptor_json` is available. Returns `None` (with a warning) for
/// types that cannot be losslessly recovered from the string tag alone.
fn synthesize_collection_type(meta: &CollectionMeta) -> Option<CollectionType> {
    match meta.collection_type.as_str() {
        // Lite's local `create_collection` persists the legacy tag
        // "document" (not the canonical "document_schemaless", which is
        // rejected as a deprecated alias by `CollectionType::from_str`).
        // A schemaless collection type carries no column schema, so synthesis
        // is exact. The declared columns travel in the descriptor's `fields`.
        "document" | "document_schemaless" => Some(CollectionType::document()),
        "kv" => {
            let Some(config_json) = &meta.config_json else {
                tracing::warn!(
                    collection = %meta.name,
                    "kv collection missing config_json; cannot announce without a schema"
                );
                return None;
            };
            match sonic_rs::from_str::<nodedb_types::KvConfig>(config_json) {
                Ok(cfg) => Some(CollectionType::KeyValue(cfg)),
                Err(e) => {
                    tracing::warn!(
                        collection = %meta.name,
                        error = %e,
                        "kv collection config_json failed to deserialize; cannot announce"
                    );
                    None
                }
            }
        }
        // Columnar-family types carry no column schema in `CollectionType`
        // itself, so the placeholder-free `FromStr` parse is exact.
        "columnar" | "timeseries" | "spatial" => match meta.collection_type.parse() {
            Ok(ct) => Some(ct),
            Err(e) => {
                tracing::warn!(
                    collection = %meta.name,
                    error = %e,
                    "failed to parse columnar-family collection type; cannot announce"
                );
                None
            }
        },
        "document_strict" => {
            tracing::warn!(
                collection = %meta.name,
                "strict collection without descriptor_json cannot be announced \
                 (FromStr yields an empty placeholder schema)"
            );
            None
        }
        other => {
            tracing::warn!(
                collection = %meta.name,
                collection_type = other,
                "unrecognized collection type; cannot announce"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_meta(collection_type: &str) -> CollectionMeta {
        CollectionMeta {
            name: "widgets".to_string(),
            collection_type: collection_type.to_string(),
            created_at_ms: 0,
            fields: Vec::new(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        }
    }

    #[test]
    fn descriptor_json_roundtrips_verbatim() {
        let descriptor = CollectionDescriptor {
            tenant_id: 7,
            database_id: DatabaseId::new(42),
            name: "widgets".into(),
            collection_type: CollectionType::document(),
            bitemporal: true,
            crdt: false,
            fields: vec![("email".into(), "string".into())],
            primary: PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: PartitionStrategy::CollectionHomed,
            declared_primary_key: vec!["id".into()],
            descriptor_version: 3,
            added_columns: Vec::new(),
        };
        let mut meta = base_meta("document");
        meta.descriptor_json = Some(sonic_rs::to_string(&descriptor).unwrap());

        let out = descriptor_from_meta(&meta, 1).expect("descriptor should roundtrip");
        assert_eq!(out, descriptor);
        let other = descriptor_from_meta(&meta, 99).expect("descriptor should roundtrip");
        assert_eq!(other.tenant_id, 7);
    }

    #[test]
    fn synthesized_descriptor_carries_passed_tenant() {
        let meta = base_meta("document");
        let out = descriptor_from_meta(&meta, 77).expect("document should synthesize");
        assert_eq!(out.tenant_id, 77);
    }

    #[test]
    fn synthesized_descriptor_preserves_crdt_flag() {
        let mut meta = base_meta("document");
        meta.crdt = true;
        let out = descriptor_from_meta(&meta, 1).expect("document should synthesize");
        assert!(out.crdt);

        let plain = base_meta("document");
        let plain_out = descriptor_from_meta(&plain, 1).expect("document should synthesize");
        assert!(!plain_out.crdt);
    }

    #[test]
    fn document_synthesizes_schemaless() {
        let mut meta = base_meta("document");
        meta.fields = vec![
            ("d".into(), "DECIMAL(10,2)".into()),
            ("g".into(), "INT GENERATED ALWAYS AS (n * 2)".into()),
            ("v".into(), "any".into()),
        ];
        let out = descriptor_from_meta(&meta, 1).expect("document should synthesize");
        assert!(out.collection_type.is_schemaless());
        assert_eq!(out.primary, PrimaryEngine::Document);
        // The declared fields travel verbatim and in order.
        assert_eq!(out.fields, meta.fields);
    }

    #[test]
    fn kv_rebuilds_from_config_json() {
        let schema = nodedb_types::columnar::StrictSchema::new(vec![
            nodedb_types::columnar::ColumnDef::required(
                "key",
                nodedb_types::columnar::ColumnType::String,
            )
            .with_primary_key(),
        ])
        .unwrap();
        let config = nodedb_types::KvConfig {
            schema,
            ttl: None,
            capacity_hint: 0,
            inline_threshold: nodedb_types::kv::KV_DEFAULT_INLINE_THRESHOLD,
        };
        let mut meta = base_meta("kv");
        meta.config_json = Some(sonic_rs::to_string(&config).unwrap());

        let out = descriptor_from_meta(&meta, 1).expect("kv should rebuild");
        assert!(out.collection_type.is_kv());
        assert_eq!(out.primary, PrimaryEngine::KeyValue);
        assert_eq!(out.declared_primary_key, vec!["key"]);
    }

    #[test]
    fn kv_without_config_json_is_none() {
        let meta = base_meta("kv");
        assert!(descriptor_from_meta(&meta, 1).is_none());
    }

    #[test]
    fn strict_without_descriptor_json_is_none() {
        let meta = base_meta("document_strict");
        assert!(descriptor_from_meta(&meta, 1).is_none());
    }

    #[test]
    fn unrecognized_type_is_none() {
        let meta = base_meta("bogus");
        assert!(descriptor_from_meta(&meta, 1).is_none());
    }

    #[test]
    fn synthesized_descriptor_carries_descriptor_version() {
        let mut meta = base_meta("document");
        meta.descriptor_version = 0;
        let clamped = descriptor_from_meta(&meta, 1).expect("document should synthesize");
        assert_eq!(clamped.descriptor_version, 1);

        meta.descriptor_version = 4;
        meta.fields = vec![("tag".into(), "any".into())];
        let bumped = descriptor_from_meta(&meta, 1).expect("document should synthesize");
        assert_eq!(bumped.descriptor_version, 4);
        assert_eq!(bumped.fields, vec![("tag".into(), "any".into())]);
    }

    #[test]
    fn schemaless_synthesized_descriptor_emits_declared_primary_key() {
        let mut custom = base_meta("document");
        custom.fields = vec![
            ("sku".into(), "TEXT PRIMARY KEY".into()),
            ("qty".into(), "INT".into()),
        ];
        let custom_out = descriptor_from_meta(&custom, 1).expect("custom pk");
        assert_eq!(custom_out.declared_primary_key, vec!["sku"]);

        let mut explicit_id = base_meta("document");
        explicit_id.fields = vec![("id".into(), "TEXT PRIMARY KEY".into())];
        let id_out = descriptor_from_meta(&explicit_id, 1).expect("explicit id pk");
        assert_eq!(id_out.declared_primary_key, vec!["id"]);

        let mut undeclared = base_meta("document");
        undeclared.fields = vec![("qty".into(), "INT".into())];
        let undeclared_out = descriptor_from_meta(&undeclared, 1).expect("undeclared");
        assert!(undeclared_out.declared_primary_key.is_empty());
    }
}
