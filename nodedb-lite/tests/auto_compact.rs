// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the auto-compaction background task.
//!
//! Each tick of the task reads the store's garbage estimate. It repacks the
//! store only when the free pages reach one in four of the allocated pages.
//! The churn below writes 2000 rows and deletes 1900 of them, so its free
//! pages pass that ratio by a wide margin. Each test asserts the ratio holds
//! before it waits on the task, so a churn too small to trigger a pass fails
//! loudly instead of passing for the wrong reason.

use std::time::Duration;

use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, StorageEngine};

/// Rows the churn writes.
const ROWS: u32 = 2_000;
/// Leading rows the churn deletes. Rows `DELETED..ROWS` survive.
const DELETED: u32 = 1_900;
/// Bytes per row value.
const VALUE_LEN: usize = 1_024;
/// How long a test waits for the background task.
const DEADLINE: Duration = Duration::from_secs(30);

/// Write every row, flush, delete the leading rows, flush. The deletes free
/// the pages of nearly the whole tree.
async fn churn<S: StorageEngine>(db: &NodeDbLite<S>) {
    for i in 0..ROWS {
        db.kv_put("col", &format!("k{i:05}"), &[0xCDu8; VALUE_LEN])
            .await
            .expect("kv_put");
    }
    db.flush().await.expect("flush after writes");
    for i in 0..DELETED {
        db.kv_delete("col", &format!("k{i:05}"))
            .await
            .expect("kv_delete");
    }
    db.flush().await.expect("flush after deletes");
}

/// A surviving row reads back intact.
async fn assert_survivor<S: StorageEngine>(db: &NodeDbLite<S>) {
    let key = format!("k{:05}", ROWS - 1);
    let got = db.kv_get("col", &key).await.expect("kv_get survivor");
    assert_eq!(
        got.as_deref(),
        Some([0xCDu8; VALUE_LEN].as_slice()),
        "surviving key must remain intact after compaction"
    );
    let gone = db
        .kv_get("col", "k00000")
        .await
        .expect("kv_get deleted key");
    assert!(gone.is_none(), "a deleted key stays deleted");
}

// ---------------------------------------------------------------------------
// auto_compact_runs_and_preserves_data
// ---------------------------------------------------------------------------

/// The open starts one compaction task, and a second start is refused. Over a
/// churned store the task repacks the free pages away, and the survivors read
/// back intact.
///
/// Every tick of the task that finds the ratio met runs a storage pass. A
/// pass declines while a reader pins the store, so the test polls the
/// estimate with a deadline instead of counting ticks.
#[tokio::test]
async fn auto_compact_runs_and_preserves_data() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("auto_compact_runs.pagedb");

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let config = LiteConfig {
        auto_compact_ms: 100,
        ..LiteConfig::default()
    };
    let db = NodeDbLite::open_with_config(storage, config)
        .await
        .expect("open db");
    assert!(
        !db.start_auto_compact(100),
        "the open already started a compaction task, so a second start is refused"
    );

    churn(&db).await;

    // The disabled test and the control below assert this churn meets the
    // ratio. Here the task can repack before the first read, so the loop
    // waits for the estimate to drop below the ratio.
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let garbage = db
            .storage()
            .garbage_estimate()
            .await
            .expect("garbage estimate");
        if !garbage.warrants_auto_compaction() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the background task must repack a store past the free-page ratio: \
             after {DEADLINE:?} the estimate is {garbage:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_survivor(&db).await;

    // An explicit compaction still succeeds after the background loop has run.
    db.compact().await.expect("manual compact after auto");
    db.shutdown().await;
}

// ---------------------------------------------------------------------------
// start_auto_compact_starts_one_task
// ---------------------------------------------------------------------------

/// A database opened with compaction disabled accepts its first start. Every
/// later start is refused, whatever its interval.
#[tokio::test]
async fn start_auto_compact_starts_one_task() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("auto_compact_once.pagedb");

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_compact_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db");

    assert!(
        db.start_auto_compact(100),
        "the first start spawns the task"
    );
    assert!(!db.start_auto_compact(100), "a second start is refused");
    assert!(
        !db.start_auto_compact(50),
        "a new interval does not add a task"
    );
    db.shutdown().await;
}

// ---------------------------------------------------------------------------
// disabled_auto_compact_is_noop
// ---------------------------------------------------------------------------

/// With `auto_compact_ms: 0` (disabled), `start_auto_compact(0)` spawns
/// nothing and the database is otherwise fully functional. Writes persist via
/// flush, and a manual `compact()` still repacks a store the task never
/// touched.
#[tokio::test]
async fn disabled_auto_compact_is_noop() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("auto_compact_disabled.pagedb");

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let config = LiteConfig {
        auto_compact_ms: 0,
        ..LiteConfig::default()
    };
    let db = NodeDbLite::open_with_config(storage, config)
        .await
        .expect("open db");
    assert!(!db.start_auto_compact(0), "a zero interval spawns no task");

    churn(&db).await;

    // No task runs, so the garbage stays until the explicit call.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = db
        .storage()
        .garbage_estimate()
        .await
        .expect("garbage estimate");
    assert!(
        before.warrants_auto_compaction(),
        "with no task, the churn's garbage stays: {before:?}"
    );

    // The explicit API ignores the ratio gate and repacks.
    let outcome = db.compact().await.expect("manual compact");
    assert!(
        outcome.file_bytes_freed > 0,
        "the explicit compaction frees file bytes: {outcome:?}"
    );

    assert_survivor(&db).await;
}

// ---------------------------------------------------------------------------
// open_with_config_honors_auto_compact_ms
// ---------------------------------------------------------------------------

/// With `auto_compact_ms` set through `LiteConfig` alone, the background
/// task shrinks the file.
///
/// The control runs the same workload with compaction left manual. Its file
/// size after the workload is the size the configured database keeps if the
/// interval is never wired. The control's own `compact()` must free file
/// bytes, so a smaller file can only come from compaction. The test polls the
/// file size with a deadline, so a slow machine only delays it.
#[tokio::test]
async fn open_with_config_honors_auto_compact_ms() {
    // The database is a directory. Compaction truncates its `main.db`.
    fn file_len(path: &std::path::Path) -> u64 {
        let main = path.join("main.db");
        std::fs::metadata(&main)
            .unwrap_or_else(|e| panic!("read metadata of {}: {e}", main.display()))
            .len()
    }

    let dir = tempfile::tempdir().expect("tempdir");

    let control_path = dir.path().join("config_auto_compact_control.pagedb");
    let control_storage = PagedbStorageDefault::open(&control_path, Encryption::Plaintext)
        .await
        .expect("open control storage");
    let control = NodeDbLite::open_with_config(
        control_storage,
        LiteConfig {
            auto_compact_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open control db");
    churn(&control).await;
    let uncompacted_len = file_len(&control_path);
    let control_garbage = control
        .storage()
        .garbage_estimate()
        .await
        .expect("control garbage estimate");
    assert!(
        control_garbage.warrants_auto_compaction(),
        "this workload must pass the free-page ratio, or the background task \
         skips every tick; control estimate: {control_garbage:?}"
    );
    let control_outcome = control.compact().await.expect("control manual compact");
    assert!(
        control_outcome.file_bytes_freed > 0,
        "this workload must leave file bytes for compaction to free, or a smaller file \
         below proves nothing; control outcome: {control_outcome:?}"
    );

    let path = dir.path().join("config_auto_compact.pagedb");
    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_compact_ms: 100,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db");
    churn(&db).await;

    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let len = file_len(&path);
        if len < uncompacted_len {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "auto_compact_ms supplied via LiteConfig must run the background compaction: \
             after {DEADLINE:?} main.db holds {len} bytes, and the uncompacted control holds \
             {uncompacted_len}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert_survivor(&db).await;
}
