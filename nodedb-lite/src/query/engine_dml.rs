// SPDX-License-Identifier: Apache-2.0
//! SQL mutations delegate to one prepared source unit per statement.

use crate::error::LiteError;
use crate::query::document_ops::row_valid_time;
use crate::query::document_ops::unit::{
    self, DocumentMutation, DocumentTarget, DocumentWriteOptions,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::ValidTimeChange;
use nodedb_sql::types::{EngineType, ResolvedReturning, SqlValue, WriteRoute, filter::Filter};
use nodedb_types::result::QueryResult;

impl<S: StorageEngine> LiteQueryEngine<S> {
    pub(super) async fn execute_insert(
        &self,
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        args: nodedb_sql::InsertVisitArgs<'_>,
    ) -> Result<QueryResult, LiteError> {
        if args.route == WriteRoute::ColumnarFamily {
            #[cfg(feature = "columnar")]
            return crate::query::visitor::dml::columnar::insert(self, permit, args).await;
            #[cfg(not(feature = "columnar"))]
            return Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            });
        }
        let rows = args.rows.len();
        let mutations = args
            .rows
            .iter()
            .enumerate()
            .map(|(index, row)| {
                // A row that names no interval keeps the stored one. A new
                // row then stores all time.
                let interval =
                    row_valid_time::row_entry(args.collection, args.valid_time, rows, index)?;
                let valid_time = row_valid_time::plan_bounds(args.collection, interval)?
                    .map(ValidTimeChange::replace_with)
                    .unwrap_or_default();
                let fields = row
                    .iter()
                    .map(|(name, value)| {
                        Ok((
                            name.clone(),
                            crate::query::filter_convert::sql_value_to_value(value)?,
                        ))
                    })
                    .collect::<Result<std::collections::HashMap<_, _>, LiteError>>()?;
                Ok(DocumentMutation::Insert {
                    id: DocumentTarget::Row,
                    body: crate::query::visitor::dml::rows::row_to_msgpack(fields)?,
                    if_absent: args.if_absent,
                    valid_time,
                })
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        let write_check = self.rls_write_check(args.collection, crate::auth::RlsOp::Insert)?;
        unit::execute_admitted(
            self,
            permit,
            args.collection,
            mutations,
            DocumentWriteOptions::sql_with_rls("INSERT", args.returning, &write_check),
        )
        .await
    }

    pub(super) async fn execute_update(
        &self,
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        engine: &EngineType,
        request: crate::query::visitor::dml::direct::DirectUpdate<'_>,
    ) -> Result<QueryResult, LiteError> {
        if is_columnar_family(engine) {
            #[cfg(feature = "columnar")]
            return crate::query::visitor::dml::columnar::update(self, permit, request).await;
            #[cfg(not(feature = "columnar"))]
            return Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            });
        }
        crate::query::visitor::dml::direct::update(self, permit, request).await
    }

    pub(super) async fn execute_delete(
        &self,
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        collection: &str,
        engine: &EngineType,
        filters: &[Filter],
        target_keys: &[SqlValue],
        returning: Option<&ResolvedReturning>,
    ) -> Result<QueryResult, LiteError> {
        if is_columnar_family(engine) {
            #[cfg(feature = "columnar")]
            return crate::query::visitor::dml::columnar::delete(
                self,
                permit,
                collection,
                filters,
                target_keys,
                returning,
            )
            .await;
            #[cfg(not(feature = "columnar"))]
            return Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            });
        }
        crate::query::visitor::dml::direct::delete(
            self,
            permit,
            collection,
            filters,
            target_keys,
            returning,
        )
        .await
    }
}

fn is_columnar_family(engine: &EngineType) -> bool {
    matches!(
        engine,
        EngineType::Columnar | EngineType::Timeseries | EngineType::Spatial
    )
}
