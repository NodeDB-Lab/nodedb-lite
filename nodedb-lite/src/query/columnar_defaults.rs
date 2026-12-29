//! Declared defaults for omitted physical columnar insert fields.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_sql::planner::declared_type_coerce::coerce_write_literal;
use nodedb_sql::planner::defaults::{CompiledDefault, default_value_to_sql};
use nodedb_sql::types::ColumnInfo;
use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, ColumnType};

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::catalog::LiteCatalog;
use super::engine::LiteQueryEngine;

pub(super) struct ColumnarDefaults<S: StorageEngine> {
    defaults: HashMap<String, DeclaredDefault>,
    catalog: LiteCatalog<S>,
}

struct DeclaredDefault {
    compiled: CompiledDefault,
    column_type: ColumnType,
    info: ColumnInfo,
}

impl<S: StorageEngine> ColumnarDefaults<S> {
    pub(super) fn new(
        engine: &LiteQueryEngine<S>,
        columns: &[ColumnDef],
    ) -> Result<Self, LiteError> {
        let (infos, _) = super::catalog_columns::columns_from_column_defs(columns);
        let defaults = columns
            .iter()
            .zip(infos)
            .filter_map(|(column, info)| {
                column.default.as_deref().map(|text| {
                    CompiledDefault::compile(&column.name, text).map(|compiled| {
                        (
                            column.name.clone(),
                            DeclaredDefault {
                                compiled,
                                column_type: column.column_type,
                                info,
                            },
                        )
                    })
                })
            })
            .collect::<Result<_, _>>()?;
        let catalog = LiteCatalog::new(
            Arc::clone(&engine.crdt),
            Arc::clone(&engine.strict),
            #[cfg(feature = "columnar")]
            Arc::clone(&engine.columnar),
            HashMap::new(),
        )
        .with_crs(engine.crs.snapshot())
        .with_sequences(Arc::clone(&engine.sequences));
        Ok(Self { defaults, catalog })
    }

    pub(super) fn value(&self, column: &str) -> Result<Option<Value>, LiteError> {
        self.defaults
            .get(column)
            .map(|default| {
                let value = default.compiled.evaluate(&self.catalog)?;
                let value = default_value_to_sql(column, value)?;
                let value = coerce_write_literal(&default.info, value)?;
                super::coerce::coerce_sql_value(&value, &default.column_type)
            })
            .transpose()
    }
}
