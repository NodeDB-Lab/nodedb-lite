//! SqlCatalog implementation for Lite.
//!
//! Resolves collection metadata for query planning. Collections that carry
//! persisted metadata (created via DDL or materialized from an inbound sync
//! schema announcement) are surfaced from that metadata so the planner sees the
//! REAL engine, bitemporal flag, and column schema. Collections without
//! persisted metadata (implicit CRDT-only collections) fall through to
//! engine-based detection for backward compatibility.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[cfg(feature = "array")]
use nodedb_array::schema::ArraySchema;
use nodedb_crs::{CrsContext, CustomCrsSet};
use nodedb_sql::catalog::ArrayCatalogView;
use nodedb_sql::types::*;

#[cfg(feature = "columnar")]
use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::index::IndexCatalog;
use crate::nodedb::LockExt;
use crate::nodedb::collection::{CollectionMeta, is_reserved_collection};
use crate::sequence::LiteSequenceRegistry;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;

#[cfg(feature = "array")]
use super::catalog_array::array_catalog_view;

/// Catalog adapter for Lite that resolves collections from local engines.
pub struct LiteCatalog<S: StorageEngine> {
    pub(super) crdt: Arc<Mutex<CrdtEngine>>,
    pub(super) strict: Arc<StrictEngine<S>>,
    #[cfg(feature = "columnar")]
    pub(super) columnar: Arc<ColumnarEngine<S>>,
    /// Snapshot of persisted collection metadata, keyed by name. Loaded by the
    /// query engine (async) before planning, so `get_collection` can surface
    /// the real engine/bitemporal/columns without touching async storage.
    pub(super) metas: HashMap<String, CollectionMeta>,
    /// Schemas of the arrays the array engine holds, keyed by name and
    /// snapshotted before planning. The array DML and `ALTER ARRAY`
    /// planners check a statement against them. The planner refuses
    /// table-shaped statements such as `TRUNCATE` on an array by name.
    #[cfg(feature = "array")]
    arrays: HashMap<String, ArraySchema>,
    /// Secondary indexes the planner may rewrite equality lookups onto.
    indexes: Option<Arc<IndexCatalog>>,
    /// The user-defined CRSs SRIDs in the statement resolve against, after
    /// the built-in registry misses.
    crs: Arc<CustomCrsSet>,
    /// The first reserved collection the statement named. Planning fails
    /// on it, and [`LiteCatalog::take_reserved`] gives the caller the name.
    reserved: Mutex<Option<String>>,
    /// The sequences `nextval`, `currval` and `setval` read while planning.
    /// `None` refuses every accessor.
    sequences: Option<Arc<LiteSequenceRegistry>>,
    /// Optional snapshot pin governing planning for this statement.
    pub(super) pin: Option<SharedPin>,
    /// Collections and arrays inspected during planning, for post-plan epoch checks.
    touched: Mutex<HashSet<String>>,
    /// First snapshot invalidation or expiry failure observed during lookup.
    snapshot_error: Mutex<Option<LiteError>>,
}

impl<S: StorageEngine> LiteCatalog<S> {
    pub fn new(
        crdt: Arc<Mutex<CrdtEngine>>,
        strict: Arc<StrictEngine<S>>,
        #[cfg(feature = "columnar")] columnar: Arc<ColumnarEngine<S>>,
        metas: HashMap<String, CollectionMeta>,
    ) -> Self {
        Self {
            crdt,
            strict,
            #[cfg(feature = "columnar")]
            columnar,
            metas,
            #[cfg(feature = "array")]
            arrays: HashMap::new(),
            indexes: None,
            crs: Arc::new(CustomCrsSet::new()),
            reserved: Mutex::new(None),
            sequences: None,
            pin: None,
            touched: Mutex::new(HashSet::new()),
            snapshot_error: Mutex::new(None),
        }
    }

    /// Resolve sequence accessors against `sequences`.
    pub fn with_sequences(mut self, sequences: Arc<LiteSequenceRegistry>) -> Self {
        self.sequences = Some(sequences);
        self
    }

    /// Attach `pin` so lookups record touched relations and enforce collection epochs.
    pub(crate) fn with_pin(mut self, pin: Option<SharedPin>) -> Self {
        self.pin = pin;
        self
    }

    /// Take the first snapshot validation failure encountered during planning, if any.
    pub(crate) fn take_snapshot_error(&self) -> Option<LiteError> {
        self.snapshot_error.lock_or_recover().take()
    }

    /// Names of collections and arrays inspected by the planner.
    pub(crate) fn touched(&self) -> Vec<String> {
        self.touched.lock_or_recover().iter().cloned().collect()
    }

    /// Record `name` as inspected and enforce its structural epoch when snapshot-scoped.
    fn touch_relation(&self, name: &str) -> Result<(), nodedb_sql::catalog::SqlCatalogError> {
        let Some(pin) = &self.pin else {
            return Ok(());
        };
        {
            let mut touched = self.touched.lock_or_recover();
            if !touched.contains(name) {
                touched.insert(name.to_owned());
            }
        }
        if let Err(error) = pin.check_collection(name) {
            let detail = error.to_string();
            let mut slot = self.snapshot_error.lock_or_recover();
            if slot.is_none() {
                *slot = Some(error);
            }
            return Err(nodedb_sql::catalog::SqlCatalogError::Unreadable {
                relation: name.into(),
                detail,
            });
        }
        Ok(())
    }

    /// The registry an accessor reads, or the planner's refusal without one.
    fn sequence_registry(&self) -> Result<&LiteSequenceRegistry, nodedb_sql::SqlError> {
        self.sequences.as_deref().ok_or_else(|| {
            nodedb_sql::SqlError::ObjectNotInPrerequisiteState {
                object: "sequence".into(),
                detail: "sequence access unavailable: this catalog carries no sequence registry"
                    .into(),
            }
        })
    }

    /// The first reserved collection the planned statement named, if any.
    pub(crate) fn take_reserved(&self) -> Option<String> {
        self.reserved.lock_or_recover().take()
    }

    /// Resolve SRIDs against `crs` as well as the built-in registry.
    pub fn with_crs(mut self, crs: Arc<CustomCrsSet>) -> Self {
        self.crs = crs;
        self
    }

    /// Surface the document indexes of `indexes` to the planner.
    pub fn with_indexes(mut self, indexes: Arc<IndexCatalog>) -> Self {
        self.indexes = Some(indexes);
        self
    }

    /// Register the array schemas the planner can see, keyed by name.
    #[cfg(feature = "array")]
    pub fn with_arrays(mut self, arrays: HashMap<String, ArraySchema>) -> Self {
        self.arrays = arrays;
        self
    }
}

impl<S: StorageEngine> SqlCatalog for LiteCatalog<S> {
    fn supports_materialized_relation_column_aliases(&self) -> bool {
        false
    }

    fn array_exists(&self, name: &str) -> bool {
        if self.touch_relation(name).is_err() {
            return false;
        }
        #[cfg(feature = "array")]
        {
            self.arrays.contains_key(name)
        }
        #[cfg(not(feature = "array"))]
        {
            false
        }
    }

    fn lookup_array(&self, name: &str) -> Option<ArrayCatalogView> {
        if self.touch_relation(name).is_err() {
            return None;
        }
        #[cfg(feature = "array")]
        {
            self.arrays.get(name).map(array_catalog_view)
        }
        #[cfg(not(feature = "array"))]
        {
            None
        }
    }

    fn get_collection(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        name: &str,
    ) -> Result<Option<CollectionInfo>, nodedb_sql::catalog::SqlCatalogError> {
        // A statement never reads or writes a reserved collection. The
        // planner stops here, and the caller reports the recorded name.
        if is_reserved_collection(name) {
            let mut reserved = self.reserved.lock_or_recover();
            if reserved.is_none() {
                *reserved = Some(name.to_string());
            }
            drop(reserved);
            return Err(nodedb_sql::catalog::SqlCatalogError::Unreadable {
                relation: name.into(),
                detail: "the collection is reserved".into(),
            });
        }
        self.touch_relation(name)?;
        let mut info = self.resolve_collection(name).map_err(|error| {
            nodedb_sql::catalog::SqlCatalogError::Unreadable {
                relation: name.into(),
                detail: error.to_string(),
            }
        })?;
        if let Some(info) = &mut info
            && matches!(
                info.engine,
                EngineType::DocumentSchemaless | EngineType::DocumentStrict
            )
            && let Some(indexes) = &self.indexes
        {
            info.indexes = indexes.planner_specs(name);
        }
        Ok(info)
    }

    fn crs_context(&self) -> CrsContext<'_> {
        CrsContext::new(&self.crs)
    }

    fn sequence_nextval(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Result<i64, nodedb_sql::SqlError> {
        Ok(self.sequence_registry()?.nextval(name)?)
    }

    fn sequence_currval(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Result<i64, nodedb_sql::SqlError> {
        Ok(self.sequence_registry()?.currval(name)?)
    }

    fn sequence_setval(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        _tenant_id: u64,
        name: &str,
        value: i64,
    ) -> Result<i64, nodedb_sql::SqlError> {
        Ok(self.sequence_registry()?.setval(name, value)?)
    }
}

impl<S: StorageEngine> LiteCatalog<S> {
    /// The engine of collection `name`. `None` when no engine holds it.
    pub(crate) fn engine_of(&self, name: &str) -> Result<Option<EngineType>, LiteError> {
        if let Some(pin) = &self.pin {
            pin.check_collection(name)?;
        }
        Ok(self.resolve_collection(name)?.map(|info| info.engine))
    }
}

/// Bind a runtime `Value` as an AST `ParamValue` for parameterized SQL planning.
pub(super) fn value_to_param(
    v: &nodedb_types::value::Value,
) -> Result<nodedb_sql::ParamValue, LiteError> {
    use nodedb_sql::ParamValue;
    use nodedb_types::value::Value;
    if let Some(typed) = ParamValue::typed_from_value(v) {
        return Ok(typed);
    }
    match v {
        Value::Null => Ok(ParamValue::Null),
        Value::Bool(b) => Ok(ParamValue::Bool(*b)),
        Value::Integer(n) => Ok(ParamValue::Int64(*n)),
        Value::Float(f) => Ok(ParamValue::Float64(*f)),
        Value::String(s) | Value::Ulid(s) | Value::Regex(s) => Ok(ParamValue::Text(s.clone())),
        Value::Uuid(u) => Err(LiteError::InvalidTextRepresentation {
            detail: format!("invalid input syntax for type uuid: \"{u}\""),
        }),
        Value::Array(items) => Ok(ParamValue::Array(
            items
                .iter()
                .map(value_to_param)
                .collect::<Result<_, LiteError>>()?,
        )),
        Value::Object(fields) => {
            let mut fields: Vec<(&String, &Value)> = fields.iter().collect();
            fields.sort_unstable_by(|a, b| a.0.cmp(b.0));
            Ok(ParamValue::Object(
                fields
                    .into_iter()
                    .map(|(name, value)| Ok((name.clone(), value_to_param(value)?)))
                    .collect::<Result<_, LiteError>>()?,
            ))
        }
        other => Err(LiteError::BadRequest {
            detail: format!(
                "a {} value does not bind as a SQL parameter",
                other.type_name()
            ),
        }),
    }
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
