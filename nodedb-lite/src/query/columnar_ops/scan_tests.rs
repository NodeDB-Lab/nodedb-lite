use super::*;

#[test]
fn encode_materialize_empty() {
    let payload = encode_materialize_payload(&[], &[]);
    // [next_cursor: bin, entries: []] — 2-element fixarray
    assert_eq!(payload[0], 0x92); // fixarray len 2
    // next_cursor bin8 0 bytes
    assert_eq!(payload[1], 0xc4);
    assert_eq!(payload[2], 0x00);
    // entries fixarray 0
    assert_eq!(payload[3], 0x90);
}

#[test]
fn encode_materialize_one_entry() {
    let entry = b"hello";
    let cursor = b"abc";
    let payload = encode_materialize_payload(cursor, &[entry.to_vec()]);
    // Outer fixarray(2), cursor bin8(3), entries fixarray(1), entry bin8(5)
    assert_eq!(payload[0], 0x92);
    assert_eq!(payload[1], 0xc4);
    assert_eq!(payload[2], 3);
    assert_eq!(&payload[3..6], b"abc");
    assert_eq!(payload[6], 0x91); // fixarray len 1
    assert_eq!(payload[7], 0xc4);
    assert_eq!(payload[8], 5);
    assert_eq!(&payload[9..], b"hello");
}

pub(super) fn params(cut: VersionCut) -> ScanParams {
    ScanParams {
        projection: Vec::new(),
        limit: 0,
        filters_bytes: Vec::new(),
        sort_keys: Vec::new(),
        cut,
        valid_at_ms: None,
        prefilter: None,
        computed_columns: Vec::new(),
    }
}

async fn seeded(bitemporal: bool) -> LiteQueryEngine<crate::PagedbStorageMem> {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    let engine = crate::query::engine::test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("c", schema, ColumnarProfile::Plain, bitemporal)
        .await
        .expect("create");
    // Written in millisecond 1_000, updated in millisecond 2_000.
    let at_ms = |ms: i64| ms * nodedb_types::NANOS_PER_MS + 7;
    // A bitemporal collection leads its rows with the three audit cells.
    let row = |v: i64| {
        let mut row = if bitemporal {
            vec![Value::Null; 3]
        } else {
            Vec::new()
        };
        row.extend([Value::Integer(1), Value::Integer(v)]);
        row
    };
    engine
        .columnar
        .insert("c", &row(10), at_ms(1_000))
        .await
        .expect("insert");
    engine
        .columnar
        .update("c", &Value::Integer(1), &row(20), at_ms(2_000))
        .await
        .expect("update");
    engine
}

/// The row a bitemporal read of `c` returns for `v` written at `ms`.
/// A row as a scan returns it. `_ts_system` reads as epoch milliseconds.
fn stored(ms: i64, v: i64) -> Vec<Value> {
    vec![
        Value::Integer(ms),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Integer(1),
        Value::Integer(v),
    ]
}

/// `AS OF SYSTEM TIME` on a bitemporal collection reads the version of
/// its millisecond. `AS OF SYSTEM TIME NULL` reads every version with
/// its `_ts_system` ordinal, oldest first.
#[tokio::test]
async fn bitemporal_scan_reads_at_the_cut() {
    let engine = seeded(true).await;
    let read = |scope| {
        let engine = &engine;
        async move {
            let cut = scan_cut(engine, "c", scope).expect("cut");
            scan(engine, "c", params(cut)).await.expect("scan")
        }
    };
    let before = read(SystemTimeScope::AsOf(999)).await;
    assert!(before.rows.is_empty(), "nothing existed before the insert");
    let first = read(SystemTimeScope::AsOf(1_000)).await;
    assert_eq!(first.rows, vec![stored(1_000, 10)]);
    let current = read(SystemTimeScope::Current).await;
    assert_eq!(current.rows, vec![stored(2_000, 20)]);

    let all = read(SystemTimeScope::AllVersions).await;
    assert_eq!(
        all.columns,
        vec![TS_SYSTEM, "_ts_valid_from", "_ts_valid_until", "id", "v"]
    );
    assert_eq!(all.rows, vec![stored(1_000, 10), stored(2_000, 20)]);
}

/// A temporal scope on a collection that is not bitemporal, and a pinned
/// cut, answer `Unsupported`.
#[tokio::test]
async fn temporal_scope_outside_bitemporal_is_unsupported() {
    let plain = seeded(false).await;
    for scope in [SystemTimeScope::AsOf(1_000), SystemTimeScope::AllVersions] {
        assert!(matches!(
            scan_cut(&plain, "c", scope),
            Err(LiteError::Unsupported { .. })
        ));
    }
    let bitemporal = seeded(true).await;
    assert!(matches!(
        scan_cut(
            &bitemporal,
            "c",
            SystemTimeScope::Pinned {
                ordinal: 1,
                cut_marker: 0
            }
        ),
        Err(LiteError::Unsupported { .. })
    ));
}

#[test]
fn compare_values_ordering() {
    assert_eq!(
        compare_values(&Value::Integer(1), &Value::Integer(2)),
        Ordering::Less
    );
    assert_eq!(
        compare_values(&Value::String("b".into()), &Value::String("a".into())),
        Ordering::Greater
    );
    assert_eq!(
        compare_values(&Value::Null, &Value::Integer(0)),
        Ordering::Less
    );
}
