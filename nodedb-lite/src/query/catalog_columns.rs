// SPDX-License-Identifier: Apache-2.0

//! Column metadata the SQL catalog builds from engine schemas, persisted
//! collection configs and descriptor field hints.

use nodedb_sql::types::*;
use nodedb_types::columnar::{ColumnarSchema, FloatWidth, IntWidth, StrictSchema};

/// Build column metadata for one typed [`ColumnDef`].
pub(super) fn column_info_from_def(c: &nodedb_types::columnar::ColumnDef) -> ColumnInfo {
    ColumnInfo {
        name: c.name.clone(),
        data_type: convert_column_type(&c.column_type),
        nullable: c.nullable,
        is_primary_key: c.primary_key,
        default: c.default.clone(),
        raw_type: None,
        int_width: c.int_width,
        float_width: c.float_width,
    }
}

/// Build column metadata + primary key from a slice of `ColumnDef`.
///
/// Shared by `StrictSchema`/`KvConfig::schema` and `ColumnarSchema`, which
/// both carry `Vec<ColumnDef>` with identical (name, column_type, nullable,
/// default, primary_key) shape.
///
/// The declared numeric width comes from the typed `ColumnDef`, so the write
/// path (range validation) and the read path (OID and binary payload width)
/// read the same width the engine enforces.
pub(super) fn columns_from_column_defs(
    columns: &[nodedb_types::columnar::ColumnDef],
) -> (Vec<ColumnInfo>, Option<String>) {
    let cols = columns.iter().map(column_info_from_def).collect();
    let pk = columns
        .iter()
        .find(|c| c.primary_key)
        .map(|c| c.name.clone());
    (cols, pk)
}

/// Build column metadata + primary key from a strict/KV schema.
pub(super) fn columns_from_strict_schema(
    schema: &StrictSchema,
) -> (Vec<ColumnInfo>, Option<String>) {
    columns_from_column_defs(&schema.columns)
}

/// Build column metadata + primary key from a live `ColumnarSchema`.
///
/// This is the schema the columnar engine actually encodes rows against —
/// the timeseries/spatial INSERT planner needs these exact columns, not the
/// descriptor's field hints.
pub(super) fn columns_from_columnar_schema(
    schema: &ColumnarSchema,
) -> (Vec<ColumnInfo>, Option<String>) {
    columns_from_column_defs(&schema.columns)
}

/// The column a schemaless document is keyed by when no key is declared.
pub(crate) const DOCUMENT_KEY: &str = "id";

/// Whether `type_text` declares its column as `PRIMARY KEY`.
pub(crate) fn declares_key(type_text: &str) -> bool {
    nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_text).1
}

/// The column name a schemaless field list declares as `PRIMARY KEY`, if any.
pub(crate) fn declared_schemaless_key(fields: &[(String, String)]) -> Option<&str> {
    fields
        .iter()
        .find(|(_, type_hint)| declares_key(type_hint))
        .map(|(name, _)| name.as_str())
}

/// Build column metadata from `(name, type_hint)` descriptor field pairs.
///
/// The hint is the declared type text. It resolves to the SQL type a
/// schemaless or columnar-family column advertises, and it stays on the
/// column as `raw_type` with the width it declares.
pub(super) fn columns_from_fields(fields: &[(String, String)]) -> Vec<ColumnInfo> {
    fields
        .iter()
        .map(|(name, type_hint)| declared_column_info(name, type_hint))
        .collect()
}

/// Build the column metadata of a schemaless document collection from its
/// declared `(name, type_hint)` fields.
///
/// The first column is `declared_pk` when given, else `id`. It is a non-null
/// text key, whatever type its declaration names, and carries the `DEFAULT` the
/// matching field spells. Every other field follows in declaration order.
///
/// A collection with no declared field has no catalog column.
pub(super) fn columns_from_schemaless_fields(
    fields: &[(String, String)],
    declared_pk: Option<&str>,
) -> Vec<ColumnInfo> {
    if fields.is_empty() {
        return Vec::new();
    }
    let pk_name = declared_pk.unwrap_or(DOCUMENT_KEY);
    let is_key = |name: &str| name.eq_ignore_ascii_case(pk_name);
    let key_default = fields
        .iter()
        .find(|(name, _)| is_key(name))
        .and_then(|(_, type_hint)| declared_default(type_hint));
    let key = ColumnInfo {
        name: pk_name.to_string(),
        data_type: SqlDataType::String,
        nullable: false,
        is_primary_key: true,
        default: key_default,
        raw_type: None,
        int_width: None,
        float_width: None,
    };
    std::iter::once(key)
        .chain(
            fields
                .iter()
                .filter(|(name, _)| !is_key(name))
                .map(|(name, type_hint)| declared_column_info(name, type_hint)),
        )
        .collect()
}

/// The column metadata of one declared `(name, type_hint)` field.
///
/// The type, the numeric width and the `DEFAULT` all come from the declared
/// text, so `INT DEFAULT 5` and `INT NOT NULL` both resolve as `INT`.
pub(super) fn declared_column_info(name: &str, type_hint: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type: declared_sql_type(type_hint),
        nullable: true,
        is_primary_key: false,
        default: declared_default(type_hint),
        int_width: IntWidth::from_declared_type(type_hint),
        float_width: FloatWidth::from_declared_type(type_hint),
        raw_type: Some(type_hint.to_string()),
    }
}

/// The `DEFAULT` expression a declared type text carries, if any.
///
/// The shared column-type parser finds where the expression ends, so a
/// trailing modifier never joins the expression.
fn declared_default(type_hint: &str) -> Option<String> {
    nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_hint).3
}

pub(super) fn parse_strict_config(config_json: Option<&str>) -> Option<StrictSchema> {
    config_json.and_then(|s| sonic_rs::from_str::<StrictSchema>(s).ok())
}

pub(super) fn parse_kv_config(config_json: Option<&str>) -> Option<nodedb_types::KvConfig> {
    config_json.and_then(|s| sonic_rs::from_str::<nodedb_types::KvConfig>(s).ok())
}

fn convert_column_type(ct: &nodedb_types::columnar::ColumnType) -> SqlDataType {
    use nodedb_types::columnar::ColumnType;
    match ct {
        ColumnType::Int64 => SqlDataType::Int64,
        ColumnType::Float64 => SqlDataType::Float64,
        ColumnType::String => SqlDataType::String,
        ColumnType::Bool => SqlDataType::Bool,
        ColumnType::Bytes => SqlDataType::Bytes,
        // A structured column reads back as its JSON text.
        ColumnType::Json
        | ColumnType::Array
        | ColumnType::Set
        | ColumnType::Range
        | ColumnType::Record => SqlDataType::Json,
        ColumnType::Geometry => SqlDataType::Geometry,
        ColumnType::Timestamp | ColumnType::SystemTimestamp => SqlDataType::Timestamp,
        ColumnType::Timestamptz => SqlDataType::Timestamptz,
        ColumnType::Decimal(typmod) => SqlDataType::Decimal(*typmod),
        ColumnType::Uuid => SqlDataType::Uuid,
        ColumnType::Ulid | ColumnType::Regex | ColumnType::SparseVector => SqlDataType::String,
        ColumnType::Duration => SqlDataType::Int64,
        ColumnType::Vector(dim) => SqlDataType::Vector(*dim as usize),
        // `ColumnType` is non-exhaustive; an unknown type reads as bytes.
        _ => SqlDataType::Bytes,
    }
}

/// The SQL type a declared `fields` hint advertises.
///
/// A hint that names no known type resolves to `String`, the widest
/// rendering a catalog column can fall back to.
fn declared_sql_type(type_hint: &str) -> SqlDataType {
    // `any` is a field with no declared type: an untyped `DEFINE FIELD`, or
    // a field a schemaless insert named. It carries no plan-time type.
    if nodedb_types::columnar::is_untyped_declared_type(type_hint) {
        return SqlDataType::Unknown;
    }
    match nodedb_types::columnar::ColumnType::from_declared_type(type_hint) {
        Some(declared) => declared_column_type_to_sql(declared),
        None => SqlDataType::String,
    }
}

/// Map a declared column type onto the SQL type a `fields` column advertises.
///
/// A schemaless or columnar-family column stores the types below as the text
/// the client wrote, not in the strict binary encoding, so they render as
/// text or as a naive timestamp. Every other type defers to
/// [`convert_column_type`].
fn declared_column_type_to_sql(declared: nodedb_types::columnar::ColumnType) -> SqlDataType {
    use nodedb_types::columnar::ColumnType;
    match declared {
        ColumnType::Timestamptz => SqlDataType::Timestamp,
        ColumnType::SystemTimestamp => SqlDataType::String,
        ColumnType::Geometry
        | ColumnType::Json
        | ColumnType::Vector(_)
        | ColumnType::Duration
        | ColumnType::Array
        | ColumnType::Set
        | ColumnType::Range
        | ColumnType::Record => SqlDataType::String,
        other => convert_column_type(&other),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType, DecimalTypmod};

    use super::*;

    #[test]
    fn typed_columns_carry_declared_widths_and_no_raw_type() {
        let columns = vec![
            ColumnDef::nullable("s", ColumnType::Int64).with_declared_width("SMALLINT"),
            ColumnDef::nullable("r", ColumnType::Float64).with_declared_width("REAL"),
        ];
        let (infos, _) = columns_from_column_defs(&columns);
        assert_eq!(infos[0].int_width, Some(IntWidth::I16));
        assert_eq!(infos[1].float_width, Some(FloatWidth::F32));
        assert!(infos.iter().all(|c| c.raw_type.is_none()));
    }

    #[test]
    fn typed_columns_keep_decimal_uuid_and_timestamptz() {
        let typmod = DecimalTypmod::new(5, 2).expect("valid typmod");
        assert_eq!(
            convert_column_type(&ColumnType::Decimal(Some(typmod))),
            SqlDataType::Decimal(Some(typmod))
        );
        assert_eq!(convert_column_type(&ColumnType::Uuid), SqlDataType::Uuid);
        assert_eq!(
            convert_column_type(&ColumnType::Timestamptz),
            SqlDataType::Timestamptz
        );
        assert_eq!(convert_column_type(&ColumnType::Json), SqlDataType::Json);
        assert_eq!(
            convert_column_type(&ColumnType::Geometry),
            SqlDataType::Geometry
        );
    }

    #[test]
    fn declared_hints_keep_typmod_width_and_raw_text() {
        let typmod = DecimalTypmod::new(5, 2).expect("valid typmod");
        let infos = columns_from_fields(&[
            ("d".to_string(), "DECIMAL(5, 2)".to_string()),
            ("s".to_string(), "SMALLINT".to_string()),
            ("t".to_string(), "TIMESTAMPTZ".to_string()),
            ("x".to_string(), "SOMETHING_ELSE".to_string()),
        ]);
        assert_eq!(infos[0].data_type, SqlDataType::Decimal(Some(typmod)));
        assert_eq!(infos[1].int_width, Some(IntWidth::I16));
        assert_eq!(infos[2].data_type, SqlDataType::Timestamp);
        assert_eq!(infos[3].data_type, SqlDataType::String);
        assert_eq!(infos[0].raw_type.as_deref(), Some("DECIMAL(5, 2)"));
    }

    fn declared(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, type_hint)| (name.to_string(), type_hint.to_string()))
            .collect()
    }

    /// A schemaless collection with no declared field has no catalog column.
    #[test]
    fn an_undeclared_schemaless_collection_has_no_columns() {
        assert!(columns_from_schemaless_fields(&[], None).is_empty());
    }

    /// The document key comes first, marked as the primary key, and every
    /// other field follows in declaration order.
    #[test]
    fn the_schemaless_key_leads_and_is_the_primary_key() {
        let infos =
            columns_from_schemaless_fields(&declared(&[("n", "INT"), ("tag", "TEXT")]), None);
        let names: Vec<&str> = infos.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "n", "tag"]);
        assert!(infos[0].is_primary_key);
        assert!(!infos[0].nullable);
        assert_eq!(infos[0].data_type, SqlDataType::String);
        assert_eq!(infos[0].default, None);
        assert!(infos[1..].iter().all(|c| !c.is_primary_key && c.nullable));
    }

    /// A declared `id` field is the key column once, as text, with its
    /// declared DEFAULT.
    #[test]
    fn a_declared_key_keeps_its_default() {
        let fields = declared(&[("n", "INT"), ("id", "INT PRIMARY KEY DEFAULT 'k1'")]);
        let infos = columns_from_schemaless_fields(&fields, declared_schemaless_key(&fields));
        let names: Vec<&str> = infos.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "n"]);
        assert!(infos[0].is_primary_key);
        assert_eq!(infos[0].data_type, SqlDataType::String);
        assert_eq!(infos[0].default.as_deref(), Some("'k1'"));
        assert_eq!(infos[0].raw_type, None);
    }

    /// A custom declared key leads, preserves its DEFAULT, and leaves a
    /// non-key `id` field as a regular nullable column.
    #[test]
    fn a_custom_declared_key_leads_and_detects_primary_key_case_insensitively() {
        let fields = declared(&[
            ("qty", "INT"),
            ("SKU", "TEXT PRIMARY KEY DEFAULT 'p0'"),
            ("id", "TEXT"),
        ]);
        assert_eq!(declared_schemaless_key(&fields), Some("SKU"));
        let infos = columns_from_schemaless_fields(&fields, Some("sku"));
        let names: Vec<&str> = infos.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["sku", "qty", "id"]);
        assert!(infos[0].is_primary_key);
        assert!(!infos[0].nullable);
        assert_eq!(infos[0].default.as_deref(), Some("'p0'"));
        assert!(!infos[2].is_primary_key);
        assert!(infos[2].nullable);

        let synced = declared(&[("slug", "string"), ("title", "TEXT")]);
        assert_eq!(declared_schemaless_key(&synced), None);
        let synced_infos = columns_from_schemaless_fields(&synced, Some("slug"));
        assert_eq!(synced_infos[0].name, "slug");
        assert!(synced_infos[0].is_primary_key);
        assert_eq!(synced_infos[1].name, "title");
    }

    /// A declared field keeps its DEFAULT expression.
    #[test]
    fn a_declared_field_keeps_its_default() {
        let infos = columns_from_schemaless_fields(
            &declared(&[
                ("n", "INT DEFAULT 5"),
                ("u", "TEXT DEFAULT UUID_V7"),
                ("plain", "INT"),
            ]),
            None,
        );
        assert_eq!(infos[1].default.as_deref(), Some("5"));
        assert_eq!(infos[2].default.as_deref(), Some("UUID_V7"));
        assert_eq!(infos[3].default, None);
    }

    /// A trailing `DEFAULT` or `NOT NULL` leaves the declared integer type
    /// intact, the same as a bare `INT`.
    #[test]
    fn integer_modifiers_keep_the_declared_type() {
        let infos = columns_from_schemaless_fields(
            &declared(&[
                ("d", "INT DEFAULT 5"),
                ("nn", "INT NOT NULL"),
                ("plain", "INT"),
            ]),
            None,
        );
        let plain = &infos[3];
        assert_eq!(plain.data_type, SqlDataType::Int64);
        for column in &infos[1..3] {
            assert_eq!(column.data_type, plain.data_type, "{}", column.name);
            assert_eq!(column.int_width, plain.int_width, "{}", column.name);
        }
    }

    /// An `any` field carries no plan-time type and keeps its raw text.
    #[test]
    fn an_any_field_is_unknown_in_the_schemaless_catalog() {
        let infos = columns_from_schemaless_fields(&declared(&[("v", "any")]), None);
        assert_eq!(infos[1].data_type, SqlDataType::Unknown);
        assert_eq!(infos[1].raw_type.as_deref(), Some("any"));
    }

    /// A field with no declared type carries no plan-time type.
    #[test]
    fn an_untyped_field_has_no_plan_time_type() {
        assert_eq!(declared_sql_type("any"), SqlDataType::Unknown);
        assert_eq!(declared_sql_type("ANY DEFAULT 1"), SqlDataType::Unknown);
        assert_eq!(declared_sql_type("DECIMAL"), SqlDataType::Decimal(None));
    }
}
