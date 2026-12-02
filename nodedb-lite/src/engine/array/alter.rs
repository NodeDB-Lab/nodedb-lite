// SPDX-License-Identifier: Apache-2.0

//! `ALTER ARRAY`: retention policy, georef and attr metadata changes.
//!
//! A change rewrites the catalog entry and the live array state together.
//! A schema change keeps `content_msgpack`, so `schema_hash` and every
//! stored segment stay valid.

use std::sync::Arc;

use nodedb_array::schema::ArraySchema;
use nodedb_types::config::retention::BitemporalRetention;

use crate::engine::array::catalog::{ArrayCatalog, hash_schema};
use crate::engine::array::engine::ArrayEngineState;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// One `ALTER ARRAY` change.
///
/// Each retention field: `None` keeps it, `Some(None)` clears it, and
/// `Some(Some(v))` sets it.
#[derive(Debug, Default)]
pub struct ArrayAlter {
    pub audit_retain_ms: Option<Option<i64>>,
    pub minimum_audit_retain_ms: Option<Option<u64>>,
    /// The re-encoded schema. `None` keeps the schema.
    pub schema: Option<ArraySchema>,
}

impl ArrayEngineState {
    /// Apply `alter` to array `name` and persist it.
    ///
    /// Refuses a retention below the retention floor, and a schema that
    /// changes more than the georef and the attr metadata.
    pub async fn alter_array<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
        alter: ArrayAlter,
    ) -> Result<(), LiteError> {
        let ArrayAlter {
            audit_retain_ms,
            minimum_audit_retain_ms,
            schema,
        } = alter;
        let (cur_schema, cur_schema_hash) = {
            let state = self.arrays.get(name).ok_or_else(|| LiteError::BadRequest {
                detail: format!("ALTER ARRAY {name}: array not found"),
            })?;
            (state.schema.clone(), state.schema_hash)
        };
        let mut catalog = ArrayCatalog::open(Arc::clone(storage)).await?;
        let mut entry = catalog
            .get(name)
            .cloned()
            .ok_or_else(|| LiteError::Storage {
                detail: format!("ALTER ARRAY {name}: the array has no catalog entry"),
            })?;

        if let Some(retain) = audit_retain_ms {
            entry.audit_retain_ms = retain;
        }
        if let Some(floor) = minimum_audit_retain_ms {
            entry.minimum_audit_retain_ms = floor;
        }
        check_retention_floor(name, entry.audit_retain_ms, entry.minimum_audit_retain_ms)?;

        if let Some(altered) = &schema {
            let content = |s: &ArraySchema| {
                s.content_msgpack()
                    .map_err(|e| crate::engine::array::errors::array_error("ALTER ARRAY", e))
            };
            if altered.name != cur_schema.name
                || content(altered)? != content(&cur_schema)?
                || hash_schema(altered)? != cur_schema_hash
            {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "ALTER ARRAY {name}: the altered schema changes more than the georef \
                         and the attr metadata"
                    ),
                });
            }
            entry.schema_bytes =
                zerompk::to_msgpack_vec(altered).map_err(|e| LiteError::Serialization {
                    detail: format!("ALTER ARRAY {name}: encode schema: {e}"),
                })?;
        }

        catalog.insert(entry.clone()).await?;
        self.mutate_array_sync(
            name,
            || format!("ALTER ARRAY {name}: array not found"),
            |state, _| {
                state.audit_retain_ms = entry.audit_retain_ms;
                if let Some(altered) = schema {
                    state.schema = altered;
                }
                Ok(())
            },
        )?;
        self.bump_structural(name);
        Ok(())
    }
}

/// Refuse an audit retention below the retention floor.
fn check_retention_floor(
    name: &str,
    audit_retain_ms: Option<i64>,
    minimum_audit_retain_ms: Option<u64>,
) -> Result<(), LiteError> {
    let Some(retain_ms) = audit_retain_ms else {
        return Ok(());
    };
    let audit_retain_ms = u64::try_from(retain_ms).map_err(|_| LiteError::BadRequest {
        detail: format!("ALTER ARRAY {name}: audit_retain_ms {retain_ms} is negative"),
    })?;
    BitemporalRetention {
        data_retain_ms: 0,
        audit_retain_ms,
        minimum_audit_retain_ms: minimum_audit_retain_ms.unwrap_or(0),
    }
    .validate()
    .map_err(|e| LiteError::BadRequest {
        detail: format!("ALTER ARRAY {name}: {e}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use nodedb_array::schema::{
        ArraySchemaBuilder, AttrMeta, AttrSpec, AttrType, DimSpec, DimType,
    };
    use nodedb_array::types::domain::{Domain, DomainBound};

    fn schema() -> ArraySchema {
        ArraySchemaBuilder::new("t")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .attr(AttrSpec::new("v", AttrType::UInt16, true))
            .tile_extents(vec![4])
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn attr_meta_change_persists_and_keeps_the_hash() {
        let s = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let mut engine = ArrayEngineState::open(&s).await.unwrap();
        engine
            .create_array(&s, "t", schema(), None, None)
            .await
            .unwrap();
        let hash = engine.arrays["t"].schema_hash;
        let meta = AttrMeta {
            nodata: Some(0.0),
            scale: Some(0.5),
            offset: Some(1.0),
            units: Some("reflectance".into()),
        };
        let altered = schema().with_attr_meta("v", meta.clone()).unwrap();
        engine
            .alter_array(
                &s,
                "t",
                ArrayAlter {
                    audit_retain_ms: Some(Some(60_000)),
                    schema: Some(altered),
                    ..ArrayAlter::default()
                },
            )
            .await
            .unwrap();

        let reopened = ArrayEngineState::open(&s).await.unwrap();
        let state = &reopened.arrays["t"];
        assert_eq!(state.schema.attrs[0].meta, meta);
        assert_eq!(state.schema_hash, hash);
        assert_eq!(state.audit_retain_ms, Some(60_000));
    }

    #[tokio::test]
    async fn a_content_change_is_refused() {
        let s = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let mut engine = ArrayEngineState::open(&s).await.unwrap();
        engine
            .create_array(&s, "t", schema(), None, None)
            .await
            .unwrap();
        let mut widened = schema();
        widened.attrs[0].dtype = AttrType::Int64;
        let err = engine
            .alter_array(
                &s,
                "t",
                ArrayAlter {
                    schema: Some(widened),
                    ..ArrayAlter::default()
                },
            )
            .await;
        assert!(matches!(err, Err(LiteError::BadRequest { .. })), "{err:?}");
    }

    #[tokio::test]
    async fn a_retention_below_its_floor_is_refused() {
        let s = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let mut engine = ArrayEngineState::open(&s).await.unwrap();
        engine
            .create_array(&s, "t", schema(), None, Some(3_600_000))
            .await
            .unwrap();
        let err = engine
            .alter_array(
                &s,
                "t",
                ArrayAlter {
                    audit_retain_ms: Some(Some(1_000)),
                    ..ArrayAlter::default()
                },
            )
            .await;
        assert!(matches!(err, Err(LiteError::BadRequest { .. })), "{err:?}");
    }
}
