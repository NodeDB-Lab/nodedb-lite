//! Strict document engine: Binary Tuple CRUD against the StorageEngine.
//!
//! Each strict collection stores rows as Binary Tuples in the `Strict`
//! namespace, keyed by an exact collection prefix and complete typed primary key.
//! The schema is stored
//! in the `Meta` namespace as `strict_schema:{collection}`.
//!
//! Uses the `nodedb-strict` crate for encoding/decoding and Arrow extraction.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use nodedb_strict::{StrictError, TupleDecoder, TupleEncoder};
use nodedb_types::Namespace;
use nodedb_types::columnar::StrictSchema;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// Meta key prefix for strict schemas in the Meta namespace.
pub(super) const META_STRICT_SCHEMA_PREFIX: &str = "strict_schema:";

/// Meta key listing all strict collections.
pub(super) const META_STRICT_COLLECTIONS: &[u8] = b"meta:strict_collections";

/// Manages all strict document collections for a NodeDbLite instance.
///
/// Holds per-collection schemas, encoders, and decoders. Delegates storage
/// to the shared `StorageEngine` under `Namespace::Strict`.
///
/// All public methods take `&self`. Mutable schema state lives behind an
/// `RwLock<HashMap<String, Arc<CollectionState>>>`. CRUD readers clone the
/// inner `Arc<CollectionState>` and drop the lock before any `.await`,
/// so the engine is `Send + Sync` and can be stored in
/// `Arc<StrictEngine<S>>` (no outer `Mutex` needed). DDL operations
/// (`create_collection`, `drop_collection`, `alter_add_column`) take the
/// write lock only to swap the map entry; storage I/O happens with the
/// lock dropped.
pub struct StrictEngine<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) collections: RwLock<HashMap<String, Arc<CollectionState>>>,
    /// Secondary indexes whose entries every row write commits in its own
    /// storage batch. Set once by the query engine.
    pub(super) indexes: std::sync::OnceLock<Arc<crate::index::IndexCatalog>>,
    pub(super) text: std::sync::OnceLock<Arc<crate::engine::fts::FtsState>>,
}

/// Read-only startup preflight retaining the exact checked storage authority.
pub(crate) struct CheckedStrictStorage<S: StorageEngine> {
    storage: Arc<S>,
    collections: HashMap<String, Arc<CollectionState>>,
}

pub struct CollectionState {
    pub(super) schema: StrictSchema,
    pub(super) encoder: TupleEncoder,
    pub(super) decoder: TupleDecoder,
    /// Column indices of PK columns (for key construction).
    pub(super) pk_indices: Vec<usize>,
    /// Maps schema version → column count at that version.
    /// Used for multi-version reads after ALTER ADD COLUMN.
    pub(super) version_column_counts: HashMap<u16, usize>,
    pub(super) key_encoder: TupleEncoder,
    pub(super) key_decoder: TupleDecoder,
}

impl CollectionState {
    pub(super) fn new(schema: StrictSchema) -> Self {
        let pk_indices: Vec<usize> = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.primary_key)
            .map(|(i, _)| i)
            .collect();
        let encoder = TupleEncoder::new(&schema);
        let decoder = TupleDecoder::new(&schema);
        // Initial version maps to current column count.
        let mut version_column_counts = HashMap::new();
        version_column_counts.insert(schema.version as u16, schema.columns.len());
        let key_schema = StrictSchema {
            columns: pk_indices
                .iter()
                .map(|&index| schema.columns[index].clone())
                .collect(),
            version: schema.version,
            dropped_columns: Vec::new(),
            bitemporal: false,
        };
        Self {
            key_encoder: TupleEncoder::new(&key_schema),
            key_decoder: TupleDecoder::new(&key_schema),
            schema,
            encoder,
            decoder,
            pk_indices,
            version_column_counts,
        }
    }
}

/// Convert a `StrictError` to `LiteError`.
pub(super) fn strict_err_to_lite(e: StrictError) -> LiteError {
    LiteError::BadRequest {
        detail: e.to_string(),
    }
}

impl<S: StorageEngine> StrictEngine<S> {
    /// Create a new empty strict engine.
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            collections: RwLock::new(HashMap::new()),
            indexes: std::sync::OnceLock::new(),
            text: std::sync::OnceLock::new(),
        }
    }

    /// Restore strict collections from storage on startup.
    pub async fn restore(storage: Arc<S>) -> Result<Self, LiteError> {
        Ok(Self::restore_checked(
            Self::check_stored_keys(storage).await?,
        ))
    }

    pub(crate) async fn check_stored_keys(
        storage: Arc<S>,
    ) -> Result<CheckedStrictStorage<S>, LiteError> {
        // Load collection list from meta.
        let list_bytes = storage
            .get(Namespace::Meta, META_STRICT_COLLECTIONS)
            .await?;
        let names: Vec<String> = match list_bytes {
            Some(bytes) => zerompk::from_msgpack(&bytes).map_err(|e| LiteError::Storage {
                detail: format!("strict collection list deserialization failed: {e}"),
            })?,
            None => Vec::new(),
        };

        // Load each schema, accumulating into a local map first to avoid
        // holding the write lock across `.await`.
        let mut loaded: HashMap<String, Arc<CollectionState>> = HashMap::new();
        for name in names {
            let meta_key = format!("{META_STRICT_SCHEMA_PREFIX}{name}");
            let schema_bytes = storage
                .get(Namespace::Meta, meta_key.as_bytes())
                .await?
                .ok_or_else(|| LiteError::Corrupted {
                    detail: format!("strict collection '{name}' has no stored schema"),
                })?;
            let schema = zerompk::from_msgpack::<StrictSchema>(&schema_bytes).map_err(|error| {
                LiteError::Corrupted {
                    detail: format!("strict schema '{name}' is malformed: {error}"),
                }
            })?;
            let state = Arc::new(CollectionState::new(schema));
            loaded.insert(name, state);
        }

        super::key_validation::check_restored(&*storage, &loaded).await?;
        Ok(CheckedStrictStorage {
            storage,
            collections: loaded,
        })
    }

    pub(crate) fn restore_checked(checked: CheckedStrictStorage<S>) -> Self {
        Self {
            storage: checked.storage,
            collections: RwLock::new(checked.collections),
            indexes: std::sync::OnceLock::new(),
            text: std::sync::OnceLock::new(),
        }
    }

    // -- Internal helpers --

    /// Look up a collection's state, returning a cloned `Arc` so callers can
    /// drop the read lock before any `.await`.
    pub(super) fn get_state(&self, collection: &str) -> Result<Arc<CollectionState>, LiteError> {
        let guard = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        guard
            .get(collection)
            .cloned()
            .ok_or_else(|| LiteError::collection_not_found("strict", collection))
    }
}
