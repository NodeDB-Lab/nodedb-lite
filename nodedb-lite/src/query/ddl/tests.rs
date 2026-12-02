//! Tests for DDL parsing and related utilities.

use nodedb_types::columnar::{ColumnType, ColumnTypeParseError};

use super::parser::{parse_column_def, parse_strict_create_sql};

// -- DDL golden tests --

#[test]
fn parse_strict_create_basic() {
    let sql = "CREATE COLLECTION customers (
        id BIGINT NOT NULL PRIMARY KEY,
        name TEXT NOT NULL,
        email TEXT,
        balance DECIMAL NOT NULL DEFAULT 0
    ) WITH storage = 'strict'";

    let (name, schema) = parse_strict_create_sql(sql).expect("parse");
    assert_eq!(name, "customers");
    assert_eq!(schema.columns.len(), 4);
    assert_eq!(schema.columns[0].name, "id");
    assert!(schema.columns[0].primary_key);
    assert!(!schema.columns[0].nullable);
    assert_eq!(schema.columns[1].name, "name");
    assert!(!schema.columns[1].nullable);
    assert_eq!(schema.columns[2].name, "email");
    assert!(schema.columns[2].nullable);
    assert_eq!(schema.columns[3].name, "balance");
    assert!(schema.columns[3].default.is_some());
    assert_eq!(schema.version, 1);
}

#[test]
fn parse_columnar_create() {
    let sql = "CREATE COLLECTION buildings (
        id BIGINT NOT NULL PRIMARY KEY,
        name TEXT,
        height FLOAT64
    ) WITH storage = 'columnar'";

    let (name, schema) = parse_strict_create_sql(sql).expect("parse");
    assert_eq!(name, "buildings");
    assert_eq!(schema.columns.len(), 3);
    assert!(schema.columns[0].primary_key);
}

#[test]
fn parse_vector_column() {
    let sql = "CREATE COLLECTION embeddings (
        id BIGINT NOT NULL PRIMARY KEY,
        emb VECTOR(768) NOT NULL
    ) WITH storage = 'strict'";

    let (_, schema) = parse_strict_create_sql(sql).expect("parse");
    assert_eq!(schema.columns.len(), 2);
    assert_eq!(schema.columns[1].column_type, ColumnType::Vector(768));
}

#[test]
fn parse_auto_rowid_when_no_pk() {
    let sql = "CREATE COLLECTION items (
        name TEXT NOT NULL,
        value FLOAT64
    ) WITH storage = 'strict'";

    let (_, schema) = parse_strict_create_sql(sql).expect("parse");
    // Should auto-generate _rowid PK.
    assert_eq!(schema.columns[0].name, "_rowid");
    assert!(schema.columns[0].primary_key);
    assert_eq!(schema.columns[0].column_type, ColumnType::Int64);
    assert_eq!(schema.columns.len(), 3); // _rowid + name + value
}

#[test]
fn parse_empty_columns_rejected() {
    let sql = "CREATE COLLECTION empty () WITH storage = 'strict'";
    assert!(parse_strict_create_sql(sql).is_err());
}

// -- Type vocabulary enforcement tests --

#[test]
fn type_vocabulary_canonical() {
    // All canonical types parse correctly.
    assert_eq!("BIGINT".parse::<ColumnType>().unwrap(), ColumnType::Int64);
    assert_eq!(
        "FLOAT64".parse::<ColumnType>().unwrap(),
        ColumnType::Float64
    );
    assert_eq!("TEXT".parse::<ColumnType>().unwrap(), ColumnType::String);
    assert_eq!("BOOL".parse::<ColumnType>().unwrap(), ColumnType::Bool);
    assert_eq!("BYTES".parse::<ColumnType>().unwrap(), ColumnType::Bytes);
    assert_eq!(
        "TIMESTAMP".parse::<ColumnType>().unwrap(),
        ColumnType::Timestamp
    );
    assert_eq!(
        "DECIMAL".parse::<ColumnType>().unwrap(),
        ColumnType::Decimal(None)
    );
    assert_eq!(
        "GEOMETRY".parse::<ColumnType>().unwrap(),
        ColumnType::Geometry
    );
    assert_eq!("UUID".parse::<ColumnType>().unwrap(), ColumnType::Uuid);
    assert_eq!(
        "VECTOR(128)".parse::<ColumnType>().unwrap(),
        ColumnType::Vector(128)
    );
}

#[test]
fn type_vocabulary_datetime_rejected() {
    assert!(matches!(
        "DATETIME".parse::<ColumnType>(),
        Err(ColumnTypeParseError::UseTimestamp)
    ));
}

#[test]
fn type_vocabulary_unknown_rejected() {
    assert!(matches!(
        "FOOBAR".parse::<ColumnType>(),
        Err(ColumnTypeParseError::Unknown(_))
    ));
}

#[test]
fn type_vocabulary_aliases() {
    // Common aliases are accepted.
    assert_eq!("INTEGER".parse::<ColumnType>().unwrap(), ColumnType::Int64);
    assert_eq!("INT".parse::<ColumnType>().unwrap(), ColumnType::Int64);
    assert_eq!("VARCHAR".parse::<ColumnType>().unwrap(), ColumnType::String);
    assert_eq!("BOOLEAN".parse::<ColumnType>().unwrap(), ColumnType::Bool);
    assert_eq!(
        "NUMERIC".parse::<ColumnType>().unwrap(),
        ColumnType::Decimal(None)
    );
}

// -- Column def parser tests --

#[test]
fn parse_column_required() {
    let col = parse_column_def("id BIGINT NOT NULL PRIMARY KEY").expect("parse");
    assert_eq!(col.name, "id");
    assert_eq!(col.column_type, ColumnType::Int64);
    assert!(!col.nullable);
    assert!(col.primary_key);
}

#[test]
fn parse_column_nullable() {
    let col = parse_column_def("email TEXT").expect("parse");
    assert_eq!(col.name, "email");
    assert_eq!(col.column_type, ColumnType::String);
    assert!(col.nullable);
    assert!(!col.primary_key);
}

#[test]
fn parse_column_with_default() {
    let col = parse_column_def("status TEXT NOT NULL DEFAULT 'active'").expect("parse");
    assert_eq!(col.name, "status");
    assert!(!col.nullable);
    assert_eq!(col.default.as_deref(), Some("'active'"));
}

#[test]
fn parse_column_vector_type() {
    let col = parse_column_def("emb VECTOR(768) NOT NULL").expect("parse");
    assert_eq!(col.column_type, ColumnType::Vector(768));
    assert!(!col.nullable);
}

// -- Generated column parser tests --

#[test]
fn parse_generated_column_variants() {
    for def in [
        "twice INT GENERATED ALWAYS AS (n * 2) STORED",
        "twice INT GENERATED ALWAYS AS (n * 2) VIRTUAL",
        "twice INT GENERATED ALWAYS AS (n * 2)",
        "twice INT GENERATED AS (n * 2)",
        "twice INT GENERATED ALWAYS AS (n * 2) NOT NULL",
        "twice INT GENERATED ALWAYS AS (n * 2) STORED NOT NULL",
    ] {
        let col = parse_column_def(def).expect(def);
        assert_eq!(col.name, "twice", "{def}");
        assert_eq!(col.column_type, ColumnType::Int64, "{def}");
        assert!(col.nullable, "{def}");
        assert!(col.generated_expr.is_some(), "{def}");
        assert_eq!(col.generated_deps, vec!["n".to_string()], "{def}");
        assert!(col.default.is_none(), "{def}");
        assert!(!col.primary_key, "{def}");
    }
}

#[test]
fn parse_generated_is_not_null_and_quoted_commas_parens() {
    let col =
        parse_column_def("has_x BOOL GENERATED ALWAYS AS (x IS NOT NULL)").expect("is not null");
    assert_eq!(col.column_type, ColumnType::Bool);
    assert!(col.nullable);
    assert!(col.generated_expr.is_some());
    assert_eq!(col.generated_deps, vec!["x".to_string()]);

    let plain_gen = parse_column_def("generated TEXT NOT NULL").expect("column named generated");
    assert_eq!(plain_gen.name, "generated");
    assert!(!plain_gen.nullable);
    assert!(plain_gen.generated_expr.is_none());

    let quoted_gen = parse_column_def("note TEXT DEFAULT 'GENERATED ALWAYS AS (1)'")
        .expect("quoted generated text in default");
    assert!(quoted_gen.generated_expr.is_none());
    assert_eq!(
        quoted_gen.default.as_deref(),
        Some("'GENERATED ALWAYS AS (1)'")
    );

    let sql = "CREATE COLLECTION items (
        id BIGINT PRIMARY KEY,
        note TEXT DEFAULT 'a, (b), ''NOT NULL''',
        full_text TEXT GENERATED ALWAYS AS (concat(note, ',', 'ok'))
    ) WITH storage = 'strict'";
    let (_, schema) = parse_strict_create_sql(sql).expect("create with quoted commas/parens");
    assert_eq!(schema.columns.len(), 3);
    assert!(schema.columns[1].nullable);
    assert_eq!(
        schema.columns[1].default.as_deref(),
        Some("'a, (b), ''NOT NULL'''")
    );
    assert!(schema.columns[2].generated_expr.is_some());
    assert_eq!(schema.columns[2].generated_deps, vec!["note".to_string()]);
}

#[test]
fn parse_generated_malformed_and_conflicting_rejected() {
    for bad in [
        "bad INT GENERATED",
        "bad INT GENERATED ALWAYS",
        "bad INT GENERATED ALWAYS AS",
        "bad INT GENERATED ALWAYS AS ()",
        "bad INT GENERATED ALWAYS AS (n +)",
        "bad INT GENERATED ALWAYS AS (n * 2) garbage",
        "bad INT GENERATED ALWAYS AS (n * 2) STORED VIRTUAL",
        "bad INT GENERATED ALWAYS AS (n * 2) NOT",
        "bad INT STORED",
        "bad INT GENERATED ALWAYS AS (n * 2) PRIMARY KEY",
        "bad INT PRIMARY KEY GENERATED ALWAYS AS (n * 2)",
        "bad INT DEFAULT 0 GENERATED ALWAYS AS (n * 2)",
        "bad INT GENERATED ALWAYS AS (n * 2) DEFAULT 0",
    ] {
        assert!(parse_column_def(bad).is_err(), "expected error for: {bad}");
    }
}

#[test]
fn strict_create_rejects_unknown_dep_and_cycle_accepts_out_of_order() {
    let unknown_dep = "CREATE COLLECTION bad_dep (
        id BIGINT PRIMARY KEY,
        g INT GENERATED ALWAYS AS (missing + 1)
    ) WITH storage = 'strict'";
    assert!(parse_strict_create_sql(unknown_dep).is_err());

    let self_cycle = "CREATE COLLECTION self_cyc (
        id BIGINT PRIMARY KEY,
        a INT GENERATED ALWAYS AS (a + 1)
    ) WITH storage = 'strict'";
    assert!(parse_strict_create_sql(self_cycle).is_err());

    let cycle = "CREATE COLLECTION cyc (
        id BIGINT PRIMARY KEY,
        a INT GENERATED ALWAYS AS (b + 1),
        b INT GENERATED ALWAYS AS (a + 1)
    ) WITH storage = 'strict'";
    assert!(parse_strict_create_sql(cycle).is_err());

    let out_of_order = "CREATE COLLECTION chain (
        id BIGINT PRIMARY KEY,
        quad INT GENERATED ALWAYS AS (twice * 2),
        twice INT GENERATED ALWAYS AS (id * 2)
    ) WITH storage = 'strict'";
    let (_, schema) = parse_strict_create_sql(out_of_order).expect("out-of-order valid chain");
    assert_eq!(schema.columns.len(), 3);
    assert!(schema.columns[1].generated_expr.is_some());
    assert!(schema.columns[2].generated_expr.is_some());
}

// -- Typmod & DEFAULT gate error-class tests --

#[test]
fn typed_column_def_gates_return_origin_error_codes() {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    let refusal = |def: &str| NodeDbError::from(parse_column_def(def).expect_err(def));

    for def in [
        "v DECIMAL(1001,0)",
        "v NUMERIC(5,6)",
        "v DECIMAL(29,0) NOT NULL",
    ] {
        let err = refusal(def);
        assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION, "{def}: {err}");
    }

    for def in [
        "v DECIMAL(a,2)",
        "v DATETIME",
        "v VECTOR(0)",
        "v VARCHAR(0)",
        "v INT DEFAULT",
        "v INT DEFAULT NOT NULL",
        "v INT GENERATED ALWAYS AS (n +)",
    ] {
        let err = refusal(def);
        assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{def}: {err}");
    }

    assert_eq!(
        refusal("v SMALLINT DEFAULT 999999").code(),
        ErrorCode::OVERFLOW
    );
    assert_eq!(
        refusal("v TIMESTAMP DEFAULT 'not a date'").code(),
        ErrorCode::DATATYPE_MISMATCH
    );
    assert_eq!(
        refusal("v INT DEFAULT 'abc'").code(),
        ErrorCode::INVALID_TEXT_REPRESENTATION
    );
    assert_eq!(
        refusal("v TEXT DEFAULT no_such_fn('x')").code(),
        ErrorCode::UNDEFINED_FUNCTION
    );
    assert_eq!(
        refusal("v TEXT DEFAULT LOWER(other)").code(),
        ErrorCode::SQL_NOT_ENABLED
    );

    let pk_lit = parse_column_def("id INT PRIMARY KEY DEFAULT 'k'")
        .expect("primary key literal keeps its literal");
    assert_eq!(pk_lit.default.as_deref(), Some("'k'"));
}

#[test]
fn duplicate_column_in_strict_schema_is_bad_request() {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    let err = NodeDbError::from(
        parse_strict_create_sql(
            "CREATE COLLECTION dup (id BIGINT PRIMARY KEY, x INT, x TEXT) WITH storage = 'strict'",
        )
        .expect_err("duplicate column"),
    );
    assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{err}");
}

#[test]
fn timeseries_quoted_paren_in_default_does_not_close_columns() {
    let sql = "CREATE TIMESERIES COLLECTION metrics (
        ts TIMESTAMP NOT NULL,
        note TEXT DEFAULT 'a)b',
        val FLOAT64
    ) PARTITION BY TIME(1d)";
    let (name, schema, interval, _) =
        super::timeseries::parse_timeseries_create(sql).expect("parse timeseries");
    assert_eq!(name, "metrics");
    assert_eq!(interval, "1d");
    assert_eq!(schema.columns.len(), 3);
    assert_eq!(schema.columns[1].name, "note");
    assert_eq!(schema.columns[1].default.as_deref(), Some("'a)b'"));
}
