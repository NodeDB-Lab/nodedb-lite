// SPDX-License-Identifier: Apache-2.0
//! Declared primary-key columns and the composite-key refusals.
//!
//! A composite key names a row by every key column. Only a plain columnar
//! or spatial collection keys its rows that way. Every other engine keys a
//! row by one column, so it refuses a composite key with SQLSTATE `0A000`.

use nodedb_types::columnar::ColumnDef;

use crate::error::LiteError;

/// Every `PRIMARY KEY` column of `columns`, in schema order. Empty when
/// none is declared.
pub(super) fn declared_key_columns(columns: &[ColumnDef]) -> Vec<String> {
    columns
        .iter()
        .filter(|column| column.primary_key)
        .map(|column| column.name.clone())
        .collect()
}

/// Every `PRIMARY KEY` column of a parsed `(name, type)` column list, in
/// list order. Empty when none is declared.
pub(super) fn declared_key_of_parsed(columns: &[(String, String)]) -> Vec<String> {
    columns
        .iter()
        .filter(|(_, type_str)| {
            nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str).1
        })
        .map(|(name, _)| name.to_lowercase())
        .collect()
}

/// Refuse a composite PRIMARY KEY on an engine that keys a row by one value.
///
/// `keys_every_column` is true for a plain columnar or spatial collection.
/// A document, strict, key-value or timeseries collection keys by one
/// column, and would merge rows that share it.
pub(super) fn refuse_unsupported_composite_key(
    keys_every_column: bool,
    declared_key: &[String],
) -> Result<(), LiteError> {
    if declared_key.len() < 2 || keys_every_column {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "a composite PRIMARY KEY ({}) is supported only on columnar and spatial \
             collections; declare one PRIMARY KEY column on this engine",
            declared_key.join(", ")
        ),
    })
}

/// Refuse a CONVERT of `collection` when its declared key is composite.
///
/// Every CONVERT target keys a row by one column, which a composite key has
/// no form for.
pub(super) fn refuse_composite_convert(
    collection: &str,
    declared_key: &[String],
) -> Result<(), LiteError> {
    if declared_key.len() < 2 {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "cannot CONVERT '{collection}': its composite PRIMARY KEY ({}) has no \
             one-column key on the target engine",
            declared_key.join(", ")
        ),
    })
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::ColumnType;

    use super::*;

    fn key(columns: &[&str]) -> Vec<String> {
        columns.iter().map(|c| c.to_string()).collect()
    }

    #[test]
    fn declared_key_columns_keep_schema_order() {
        let columns = vec![
            ColumnDef::required("region", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("x", ColumnType::Int64),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ];
        assert_eq!(declared_key_columns(&columns), key(&["region", "id"]));
    }

    #[test]
    fn parsed_key_columns_read_the_primary_key_keyword() {
        let columns = vec![
            ("region".to_string(), "TEXT PRIMARY KEY".to_string()),
            ("id".to_string(), "INT PRIMARY KEY".to_string()),
            ("x".to_string(), "INT".to_string()),
        ];
        assert_eq!(declared_key_of_parsed(&columns), key(&["region", "id"]));
    }

    #[test]
    fn a_composite_key_is_refused_off_the_columnar_engines() {
        assert!(matches!(
            refuse_unsupported_composite_key(false, &key(&["a", "b"])),
            Err(LiteError::Unsupported { .. })
        ));
        assert!(refuse_unsupported_composite_key(false, &key(&["a"])).is_ok());
        assert!(refuse_unsupported_composite_key(true, &key(&["a", "b"])).is_ok());
    }

    #[test]
    fn a_composite_source_refuses_conversion() {
        assert!(matches!(
            refuse_composite_convert("c", &key(&["a", "b"])),
            Err(LiteError::Unsupported { .. })
        ));
        assert!(refuse_composite_convert("c", &key(&["a"])).is_ok());
        assert!(refuse_composite_convert("c", &[]).is_ok());
    }
}
