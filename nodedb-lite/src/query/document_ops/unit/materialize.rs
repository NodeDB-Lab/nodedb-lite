// SPDX-License-Identifier: Apache-2.0

//! Declared strict candidates before exact tuple encoding.

use std::collections::HashMap;

use super::request::DocumentTarget;
use crate::engine::strict::key::StrictKey;
use crate::query::generated_columns::{
    GeneratedColumns, Recompute, refuse_strict_assigned_generated, refuse_strict_supplied_generated,
};
use nodedb_crs::CrsContext;
use nodedb_sql::types::ColumnInfo;
use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, StrictSchema};

use crate::error::LiteError;
use crate::query::columnar_defaults::ColumnarDefaults;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The fields of a document body: a plain map or a native object.
pub(super) fn decode_fields(bytes: &[u8]) -> Result<HashMap<String, Value>, LiteError> {
    match nodedb_types::decode_object(bytes).map_err(|error| LiteError::Serialization {
        detail: format!("decode document fields: {error}"),
    })? {
        Value::Object(mut fields) => {
            fields.remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD);
            Ok(fields)
        }
        _ => Err(LiteError::BadRequest {
            detail: "document body must be an object".into(),
        }),
    }
}

pub(super) fn protect_primary_key(
    collection: &str,
    field: &str,
    proposed: &Value,
    existing: &Value,
) -> Result<(), LiteError> {
    if crate::query::value_utils::value_to_string(proposed)
        != crate::query::value_utils::value_to_string(existing)
    {
        return Err(LiteError::BadRequest {
            detail: format!("primary-key column '{field}' in '{collection}' cannot change"),
        });
    }
    Ok(())
}

pub(crate) struct DeclaredRowMaterializer<S: StorageEngine> {
    columns: Vec<ColumnDef>,
    defaults: ColumnarDefaults<S>,
    infos: Vec<ColumnInfo>,
    generated: GeneratedColumns,
}

impl<S: StorageEngine> DeclaredRowMaterializer<S> {
    pub(crate) fn new(
        engine: &LiteQueryEngine<S>,
        columns: &[ColumnDef],
    ) -> Result<Self, LiteError> {
        let defaults = ColumnarDefaults::new(engine, columns)?;
        let (mut infos, _) = crate::query::catalog_columns::columns_from_column_defs(columns);
        // A key cell meets the same rule as any other cell before it is encoded.
        for info in &mut infos {
            info.is_primary_key = false;
        }
        let generated = GeneratedColumns::from_columns(columns)?;
        Ok(Self {
            columns: columns.to_vec(),
            defaults,
            infos,
            generated,
        })
    }

    pub(crate) fn insert(
        &self,
        fields: HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<Vec<Value>, LiteError> {
        self.finish_generated(self.insert_base(fields)?, crs)
    }

    /// Evaluate omitted defaults once before the source candidate chooses its fresh stamp.
    pub(crate) fn insert_base(
        &self,
        mut fields: HashMap<String, Value>,
    ) -> Result<Vec<Value>, LiteError> {
        for column in &self.columns {
            if !fields.contains_key(&column.name)
                && column.generated_expr.is_none()
                && let Some(value) = self.defaults.value(&column.name)?
            {
                fields.insert(column.name.clone(), value);
            }
        }
        self.coerce_fields(fields)
    }

    /// Evaluate generated fields after the candidate's reserved cells are final.
    pub(crate) fn finish_generated(
        &self,
        values: Vec<Value>,
        crs: &CrsContext<'_>,
    ) -> Result<Vec<Value>, LiteError> {
        if values.len() != self.columns.len() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "declared row contains {} cells for {} columns",
                    values.len(),
                    self.columns.len()
                ),
            });
        }
        if self.generated.is_empty() {
            return Ok(values);
        }
        let mut materialized = self
            .columns
            .iter()
            .zip(values)
            .map(|(column, value)| (column.name.clone(), value))
            .collect::<HashMap<_, _>>();
        self.generated
            .evaluate(&mut materialized, Recompute::All, crs, |name, value| {
                self.coerce(name, value)
            })?;
        Ok(self
            .columns
            .iter()
            .map(|column| materialized.remove(&column.name).unwrap_or(Value::Null))
            .collect())
    }

    pub(crate) fn update(
        &self,
        current: &[Value],
        assigned: HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<Vec<Value>, LiteError> {
        let mut fields: HashMap<_, _> = self
            .columns
            .iter()
            .zip(current)
            .map(|(column, value)| (column.name.clone(), value.clone()))
            .collect();
        for (name, value) in assigned {
            if let Some(column) = self
                .columns
                .iter()
                .find(|column| column.name == name && column.primary_key)
                && let Some(existing) = fields.get(&name)
                && self.coerce(&column.name, value.clone())? != *existing
            {
                return Err(LiteError::BadRequest {
                    detail: format!("primary-key column '{name}' cannot change"),
                });
            }
            fields.insert(name, value);
        }
        self.finish(fields, crs)
    }

    fn finish(
        &self,
        fields: HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<Vec<Value>, LiteError> {
        self.finish_generated(self.coerce_fields(fields)?, crs)
    }

    fn coerce_fields(&self, fields: HashMap<String, Value>) -> Result<Vec<Value>, LiteError> {
        let mut materialized = HashMap::with_capacity(self.columns.len());
        for (name, value) in fields {
            let coerced = self.coerce(&name, value)?;
            materialized.insert(name, coerced);
        }
        Ok(self
            .columns
            .iter()
            .map(|column| materialized.remove(&column.name).unwrap_or(Value::Null))
            .collect())
    }

    fn coerce(&self, name: &str, value: Value) -> Result<Value, LiteError> {
        let Some((index, column)) = self
            .columns
            .iter()
            .enumerate()
            .find(|(_, column)| column.name == name)
        else {
            return Err(LiteError::BadRequest {
                detail: format!("unknown declared column '{name}'"),
            });
        };
        let info = self.infos.get(index).ok_or_else(|| LiteError::Corrupted {
            detail: format!("declared column '{name}' has no column metadata"),
        })?;
        crate::query::declared_value::coerce_declared_value(info, &column.column_type, value)
    }
}

pub(super) struct StrictMaterializer<S: StorageEngine> {
    collection: String,
    schema: StrictSchema,
    rows: DeclaredRowMaterializer<S>,
}

impl<S: StorageEngine> StrictMaterializer<S> {
    pub(super) fn new(
        engine: &LiteQueryEngine<S>,
        collection: impl Into<String>,
        schema: &StrictSchema,
    ) -> Result<Self, LiteError> {
        Ok(Self {
            collection: collection.into(),
            schema: schema.clone(),
            rows: DeclaredRowMaterializer::new(engine, &schema.columns)?,
        })
    }

    pub(super) fn refuse_supplied_generated<'n>(
        &self,
        supplied: impl IntoIterator<Item = &'n str>,
    ) -> Result<(), LiteError> {
        refuse_strict_supplied_generated(&self.collection, &self.schema, supplied)
    }

    pub(super) fn refuse_assigned_generated<'n>(
        &self,
        assigned: impl IntoIterator<Item = &'n str>,
    ) -> Result<(), LiteError> {
        refuse_strict_assigned_generated(&self.collection, &self.schema, assigned)
    }

    pub(super) fn identity_fields(
        &self,
        target: &DocumentTarget,
    ) -> Result<HashMap<String, Value>, LiteError> {
        let columns: Vec<_> = self
            .schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .collect();
        let cells = match target {
            DocumentTarget::Row => return Err(LiteError::BadRequest { detail: "row intent requires an INSERT or UPSERT body; supply a complete key for UPDATE or DELETE".into() }),
            DocumentTarget::StrictKey(key) => key.values().to_vec(),
            DocumentTarget::DocumentId(id) => {
                let [column] = columns.as_slice() else {
                    return Err(LiteError::BadRequest { detail: "composite strict identity requires every typed primary-key cell".into() });
                };
                vec![self.rows.coerce(&column.name, Value::String(id.clone()))?]
            }
        };
        if cells.len() != columns.len() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "strict identity has {} cells, expected {}",
                    cells.len(),
                    columns.len()
                ),
            });
        }
        Ok(columns
            .into_iter()
            .zip(cells)
            .map(|(column, value)| (column.name.clone(), value))
            .collect())
    }

    pub(super) fn key(
        &self,
        target: &DocumentTarget,
        source: &crate::engine::strict::prepared::PreparedStrictUnit<S>,
    ) -> Result<StrictKey, LiteError> {
        match target {
            DocumentTarget::Row => Err(LiteError::BadRequest { detail: "row intent requires an INSERT or UPSERT body; supply a complete key for UPDATE or DELETE".into() }),
            DocumentTarget::StrictKey(key) => source.key_from_value(&key.to_value()),
            DocumentTarget::DocumentId(_) => {
                let fields = self.identity_fields(target)?;
                let value = fields.into_values().next().ok_or_else(|| LiteError::BadRequest { detail: "strict identity has no primary-key cell".into() })?;
                source.key_from_value(&value)
            }
        }
    }

    pub(super) fn insert(
        &self,
        target: &DocumentTarget,
        mut fields: HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<Vec<Value>, LiteError> {
        self.refuse_supplied_generated(fields.keys().map(String::as_str))?;
        let pk_count = self
            .schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .count();
        // Composite inserts derive their complete key from the declared body.
        if !matches!(target, DocumentTarget::Row)
            && (matches!(target, DocumentTarget::StrictKey(_)) || pk_count == 1)
        {
            for (name, identity) in self.identity_fields(target)? {
                if let Some(value) = fields.get(&name) {
                    let value = self.rows.coerce(&name, value.clone())?;
                    if value != identity {
                        return Err(LiteError::BadRequest {
                            detail: format!(
                                "payload primary-key column '{name}' differs from the strict target"
                            ),
                        });
                    }
                } else {
                    fields.insert(name, identity);
                }
            }
        }
        let mut values = self.rows.insert(fields, crs)?;
        super::super::write_helpers::default_temporal_slots(&self.schema, &mut values);
        Ok(values)
    }

    pub(super) fn update(
        &self,
        current: &[Value],
        assigned: HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<Vec<Value>, LiteError> {
        self.refuse_assigned_generated(assigned.keys().map(String::as_str))?;
        let mut values = self.rows.update(current, assigned, crs)?;
        super::super::write_helpers::default_temporal_slots(&self.schema, &mut values);
        Ok(values)
    }
}
