// SPDX-License-Identifier: Apache-2.0

use nodedb_query::scan_filter::FilterOp;
use nodedb_types::NANOS_PER_MS;

use super::*;
use crate::PagedbStorageMem;
use crate::engine::document::history::ops::{set_bitemporal, versioned_put, versioned_tombstone};
use crate::query::engine::test_engine;

fn body(version: &str) -> Vec<u8> {
    let doc = Value::Object(HashMap::from([(
        "version".to_string(),
        Value::String(version.to_string()),
    )]));
    nodedb_types::json_msgpack::value_to_msgpack(&doc).expect("encode body")
}

/// A bitemporal `docs` with `d1` at ms 100 (v1), ms 200 (v2), and a
/// delete at ms 300.
async fn history_engine() -> LiteQueryEngine<PagedbStorageMem> {
    let engine = test_engine().await;
    let storage = &*engine.storage;
    set_bitemporal(storage, "docs", true).await.expect("flag");
    let ms = |ms: i64| ms * NANOS_PER_MS;
    versioned_put(storage, "docs", "d1", &body("v1"), ms(100), None, None)
        .await
        .expect("v1");
    versioned_put(storage, "docs", "d1", &body("v2"), ms(200), None, None)
        .await
        .expect("v2");
    versioned_tombstone(storage, "docs", "d1", ms(300), None)
        .await
        .expect("delete");
    engine
}

fn documents(result: &QueryResult) -> Vec<HashMap<String, Value>> {
    assert_eq!(result.columns, vec!["id".to_string(), "data".to_string()]);
    result
        .rows
        .iter()
        .map(|row| match &row[1] {
            Value::Bytes(bytes) => match nodedb_types::json_msgpack::value_from_msgpack(bytes) {
                Ok(Value::Object(fields)) => fields,
                other => panic!("data is not an object: {other:?}"),
            },
            other => panic!("data is not bytes: {other:?}"),
        })
        .collect()
}

fn version_of(doc: &HashMap<String, Value>) -> Option<&str> {
    match doc.get("version") {
        Some(Value::String(s)) => Some(s.as_str()),
        _ => None,
    }
}

#[tokio::test]
async fn an_as_of_scan_returns_the_old_version() {
    let engine = history_engine().await;
    for (ms, expected) in [(150, "v1"), (250, "v2")] {
        let result = scan_at(&engine, "docs", ScanRead::whole(SystemTimeScope::AsOf(ms)))
            .await
            .expect("scan at cut");
        let docs = documents(&result);
        assert_eq!(docs.len(), 1, "at ms {ms}");
        assert_eq!(version_of(&docs[0]), Some(expected), "at ms {ms}");
    }
    let after_delete = scan_at(&engine, "docs", ScanRead::whole(SystemTimeScope::AsOf(350)))
        .await
        .expect("scan after delete");
    assert!(after_delete.rows.is_empty());
}

#[tokio::test]
async fn a_point_get_reads_the_version_at_the_cut() {
    let engine = history_engine().await;
    let at = |ms| point_get_at(&engine, "docs", "d1", SystemTimeScope::AsOf(ms), None);
    let v1 = at(150).await.expect("point get");
    assert_eq!(version_of(&documents(&v1)[0]), Some("v1"));
    let v2 = at(299).await.expect("point get");
    assert_eq!(version_of(&documents(&v2)[0]), Some("v2"));
    assert!(at(50).await.expect("before first").rows.is_empty());
    assert!(at(300).await.expect("at delete").rows.is_empty());
}

#[tokio::test]
async fn an_all_versions_scan_returns_every_version_with_its_times() {
    let engine = history_engine().await;
    let result = scan_at(
        &engine,
        "docs",
        ScanRead::whole(SystemTimeScope::AllVersions),
    )
    .await
    .expect("all versions");
    let docs = documents(&result);
    let shape: Vec<(Option<&str>, &Value, &Value, &Value)> = docs
        .iter()
        .map(|d| {
            (
                version_of(d),
                &d[TS_SYSTEM],
                &d[TS_VALID_FROM],
                &d[TS_VALID_UNTIL],
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            (
                Some("v1"),
                &Value::Integer(100),
                &Value::Integer(100),
                &Value::Integer(i64::MAX)
            ),
            (
                Some("v2"),
                &Value::Integer(200),
                &Value::Integer(200),
                &Value::Integer(i64::MAX)
            ),
            // The delete repeats the version it ends, under an empty
            // valid interval.
            (
                Some("v2"),
                &Value::Integer(300),
                &Value::Integer(i64::MIN),
                &Value::Integer(i64::MIN)
            ),
        ]
    );
}

#[tokio::test]
async fn a_scan_filter_matches_the_document_fields() {
    let engine = history_engine().await;
    let filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "version".into(),
        op: FilterOp::Eq,
        value: Value::String("v2".into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode filters");
    let read = ScanRead {
        filters: &filters,
        ..ScanRead::whole(SystemTimeScope::AllVersions)
    };
    let result = scan_at(&engine, "docs", read).await.expect("filtered");
    assert_eq!(result.rows.len(), 2);
}

#[tokio::test]
async fn a_temporal_scope_on_a_plain_collection_is_unsupported() {
    let engine = test_engine().await;
    for scope in [SystemTimeScope::AsOf(150), SystemTimeScope::AllVersions] {
        let err = scan_at(&engine, "plain", ScanRead::whole(scope))
            .await
            .expect_err("refused");
        assert!(
            matches!(&err, LiteError::Unsupported { detail } if detail.contains("'plain'")),
            "{err}"
        );
    }
    let err = point_get_at(&engine, "plain", "d1", SystemTimeScope::Current, Some(1))
        .await
        .expect_err("valid time refused");
    assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
}

/// A wall-clock millisecond strictly between the writes around it.
async fn cut_ms() -> i64 {
    tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    let ms = crate::runtime::now_millis_i64();
    tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    ms
}

#[tokio::test]
async fn a_strict_collection_reads_its_row_history_at_a_cut() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let engine = test_engine().await;
    let schema = StrictSchema::new_bitemporal(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
    ])
    .expect("schema");
    engine
        .strict
        .create_collection("people", schema)
        .await
        .expect("create");
    let row = |name: &str| {
        vec![
            Value::Integer(0),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::String("p1".into()),
            Value::String(name.into()),
        ]
    };
    engine
        .strict
        .insert(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "people",
            &row("ann"),
        )
        .await
        .expect("insert");
    let inserted = cut_ms().await;
    let rename = HashMap::from([("name".to_string(), Value::String("bea".into()))]);
    engine
        .strict
        .update(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "people",
            &Value::String("p1".into()),
            &rename,
        )
        .await
        .expect("update");
    let updated = cut_ms().await;
    engine
        .strict
        .delete(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "people",
            &Value::String("p1".into()),
        )
        .await
        .expect("delete");
    let deleted = cut_ms().await;

    let names = |result: &QueryResult| -> Vec<Value> {
        let at = result
            .columns
            .iter()
            .position(|c| c == "name")
            .expect("name column");
        result.rows.iter().map(|r| r[at].clone()).collect()
    };
    for (ms, expected) in [(inserted, vec!["ann"]), (updated, vec!["bea"])] {
        let result = scan_at(
            &engine,
            "people",
            ScanRead::whole(SystemTimeScope::AsOf(ms)),
        )
        .await
        .expect("scan at cut");
        let expected: Vec<Value> = expected
            .into_iter()
            .map(|n| Value::String(n.into()))
            .collect();
        assert_eq!(names(&result), expected, "at ms {ms}");
        let got = point_get_at(&engine, "people", "p1", SystemTimeScope::AsOf(ms), None)
            .await
            .expect("point get at cut");
        assert_eq!(names(&got), expected, "point get at ms {ms}");
    }
    let gone = scan_at(
        &engine,
        "people",
        ScanRead::whole(SystemTimeScope::AsOf(deleted)),
    )
    .await
    .expect("scan after delete");
    assert!(gone.rows.is_empty());
    let every = scan_at(
        &engine,
        "people",
        ScanRead::whole(SystemTimeScope::AllVersions),
    )
    .await
    .expect("all versions");
    assert_eq!(
        names(&every),
        vec![Value::String("ann".into()), Value::String("bea".into())]
    );
}

#[tokio::test]
async fn an_all_versions_point_get_is_unsupported() {
    let engine = history_engine().await;
    let err = point_get_at(&engine, "docs", "d1", SystemTimeScope::AllVersions, None)
        .await
        .expect_err("refused");
    assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
}

#[tokio::test]
async fn history_scans_decode_canonical_document_identities() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    for (collection, id, version) in [
        ("a", "b:c", "one"),
        ("a:b", "c", "two"),
        ("a", "\0文", "three"),
        ("a", "", "four"),
    ] {
        versioned_put(&storage, collection, id, &body(version), -10, None, None)
            .await
            .unwrap();
    }
    let cut = HistoryCut {
        cut: VersionCut::At(0),
        valid_at_ms: None,
    };
    let mut rows = history_rows(&storage, "a", cut).await.unwrap();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        rows.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
        vec!["", "\0文", "b:c"]
    );
    assert_eq!(version_of(&rows[2].1), Some("one"));
    let neighbor = history_rows(&storage, "a:b", cut).await.unwrap();
    assert_eq!(neighbor[0].0, "c");
    assert_eq!(version_of(&neighbor[0].1), Some("two"));
}
