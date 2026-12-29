// SPDX-License-Identifier: Apache-2.0

//! `CREATE SPATIAL_REF_SYS` and `DROP SPATIAL_REF_SYS`, with Origin's
//! validation, errors and error codes.
//!
//! Codes come from the user range only. A dropped code stays a tombstone
//! and is never reused, so stored data that names it fails to resolve
//! instead of changing meaning.
//!
//! Each change holds the catalog's write right from the read of the current
//! set to the swap, and stores the next set before any statement sees it.

use nodedb_crs::{CustomCrsSet, Srid};
use nodedb_sql::ddl_ast::CrsTextFormat;
use nodedb_types::KvConfig;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::crs::{SridReferrers, dependents_message, parse_definition, user_srid};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// `CREATE SPATIAL_REF_SYS <code> (NAME '..', PROJ|PROJJSON|WKT2 '..')`.
    ///
    /// A code outside the user range or a definition that does not parse
    /// refuses with `DATA_EXCEPTION`. A live or dropped code refuses with
    /// `ALREADY_EXISTS`.
    pub(in crate::query) async fn handle_create_spatial_ref_sys(
        &self,
        code: u64,
        name: &str,
        format: CrsTextFormat,
        definition: &str,
    ) -> Result<QueryResult, LiteError> {
        let srid = user_srid(code)?;
        let def = parse_definition(srid, name.trim(), format, definition)?;
        let write = self.crs.begin_write().await;
        let mut next = CustomCrsSet::clone(&write.current());
        next.define(def)?;
        write.commit(&*self.storage, next).await?;
        Ok(QueryResult::empty())
    }

    /// `DROP SPATIAL_REF_SYS <code>`.
    ///
    /// A code that is not live refuses with `UNDEFINED_OBJECT`. A code that
    /// a definition names in an SRID role stays live, and the drop refuses
    /// with `DEPENDENT_OBJECTS_EXIST` naming every such definition. A stored
    /// geometry that carries the code keeps it, and a read of it reports
    /// the code as dropped.
    pub(in crate::query) async fn handle_drop_spatial_ref_sys(
        &self,
        code: u64,
    ) -> Result<QueryResult, LiteError> {
        let srid = user_srid(code)?;
        let write = self.crs.begin_write().await;
        let mut next = CustomCrsSet::clone(&write.current());
        next.drop_crs(srid)?;
        let referrers = self.srid_referrers(srid).await?;
        if !referrers.is_empty() {
            return Err(LiteError::DependentObjectsExist {
                object: format!("SRID {srid}"),
                detail: dependents_message(srid, &referrers),
            });
        }
        write.commit(&*self.storage, next).await?;
        Ok(QueryResult::empty())
    }

    /// Store `set` whole and adopt it, as `MetaOp::SetCustomCrsSet` asks.
    pub(in crate::query) async fn install_custom_crs_set(
        &self,
        set: CustomCrsSet,
    ) -> Result<(), LiteError> {
        let write = self.crs.begin_write().await;
        write.commit(&*self.storage, set).await
    }

    /// Every definition that names `srid`, one line each, sorted.
    async fn srid_referrers(&self, srid: Srid) -> Result<Vec<String>, LiteError> {
        let mut scan = SridReferrers::new(srid);

        let metas =
            crate::nodedb::collection::ddl::load_persisted_collection_metas(self.storage.as_ref())
                .await
                .map_err(|e| LiteError::Storage {
                    detail: format!("read collection definitions: {e}"),
                })?;
        for (name, meta) in &metas {
            for (field, type_text) in &meta.fields {
                scan.field_type(name, field, type_text);
            }
            if let Some(json) = meta.config_json.as_deref() {
                if let Ok(config) = sonic_rs::from_str::<KvConfig>(json) {
                    scan.columns(name, &config.schema.columns);
                } else if let Ok(schema) = sonic_rs::from_str::<StrictSchema>(json) {
                    scan.columns(name, &schema.columns);
                }
            }
            if let Some(json) = meta.descriptor_json.as_deref() {
                let descriptor: CollectionDescriptor =
                    sonic_rs::from_str(json).map_err(|e| LiteError::Serialization {
                        detail: format!("decode descriptor of collection '{name}': {e}"),
                    })?;
                scan.collection_type(name, &descriptor.collection_type);
            }
        }

        for name in self.strict.collection_names() {
            if let Some(schema) = self.strict.schema(&name) {
                scan.columns(&name, &schema.columns);
            }
        }
        #[cfg(feature = "columnar")]
        for name in self.columnar.collection_names()? {
            if let Some(schema) = self.columnar.schema(&name)? {
                scan.columns(&name, &schema.columns);
            }
        }

        for def in self.indexes.defs() {
            if let Some(predicate) = &def.predicate {
                scan.index_predicate(&def.collection, &def.name, &predicate.expr);
            }
        }

        #[cfg(feature = "array")]
        for (name, array) in crate::engine::array::published::arrays_view(&self.array_state).await?
        {
            scan.array_georef(&name, array.schema.georef.as_ref().map(|g| g.srid));
        }

        Ok(scan.into_sorted())
    }
}
