//! Identity columns for columnar-family SQL schemas.

use nodedb_types::DEFAULT_IDENTITY_COLUMN;
use nodedb_types::columnar::{ColumnDef, ColumnType};

pub(super) fn with_columnar_identity(mut columns: Vec<ColumnDef>) -> Vec<ColumnDef> {
    if columns.iter().any(|column| column.primary_key) {
        return columns;
    }
    if let Some(identity) = columns
        .iter_mut()
        .find(|column| column.name == DEFAULT_IDENTITY_COLUMN)
    {
        identity.primary_key = true;
        identity.nullable = false;
        if identity.column_type == ColumnType::String && identity.default.is_none() {
            identity.default = Some("UUID_V7".into());
        }
    } else {
        columns.insert(
            0,
            ColumnDef::required(DEFAULT_IDENTITY_COLUMN, ColumnType::String)
                .with_primary_key()
                .with_default("UUID_V7"),
        );
    }
    columns
}

pub(super) fn with_timeseries_identity(mut columns: Vec<ColumnDef>) -> Vec<ColumnDef> {
    if columns.iter().any(|column| column.primary_key) {
        return columns;
    }
    let names = columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<std::collections::HashSet<_>>();
    let mut name = nodedb_types::ROWID_COLUMN.to_string();
    let mut suffix = 0;
    while names.contains(name.as_str()) {
        suffix += 1;
        name = format!("{}_{suffix}", nodedb_types::ROWID_COLUMN);
    }
    columns.insert(
        0,
        ColumnDef::required(name, ColumnType::String)
            .with_primary_key()
            .with_default("UUID_V7"),
    );
    columns
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn implicit_identity_preserves_column_attributes() {
        let supplied = ColumnDef::nullable("n", ColumnType::Int64)
            .with_declared_width("SMALLINT")
            .with_default("7");
        let columns = with_columnar_identity(vec![supplied.clone()]);
        assert_eq!(columns[1], supplied);
        assert_eq!(columns[0].name, DEFAULT_IDENTITY_COLUMN);
        assert!(columns[0].primary_key);
        assert!(!columns[0].nullable);
        assert_eq!(columns[0].default.as_deref(), Some("UUID_V7"));
    }

    #[test]
    fn numeric_identity_keeps_its_declared_default() {
        let columns = with_columnar_identity(vec![ColumnDef::nullable("id", ColumnType::Int64)]);
        assert_eq!(columns.len(), 1);
        assert!(columns[0].primary_key);
        assert_eq!(columns[0].default, None);
    }

    #[test]
    fn declared_primary_key_keeps_the_schema() {
        let columns = vec![ColumnDef::required("key", ColumnType::String).with_primary_key()];
        assert_eq!(with_columnar_identity(columns.clone()), columns);
    }
}
