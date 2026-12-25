//! A transaction whose caller stops waiting for the commit.

use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault};
use nodedb_types::document::Document;
use nodedb_types::value::Value;

fn doc(id: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("n", Value::Integer(1));
    doc
}

/// The commit still lands. The task that dropped it drives no open block
/// afterwards, so its plain writes and its next block run.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_commit_leaves_its_task_able_to_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = PagedbStorageDefault::open(dir.path().join("txn.db"), Encryption::Plaintext)
        .await
        .expect("open storage");
    let db = NodeDbLite::open(storage).await.expect("open db");

    let mut block = db.begin();
    block.document_put("t", doc("in-block")).await.expect("put");
    let cut = tokio::time::timeout(Duration::ZERO, block.commit()).await;
    assert!(
        cut.is_err(),
        "the commit must still be pending when dropped"
    );

    // The write waits for the commit in flight, then runs.
    db.document_put("t", doc("after"))
        .await
        .expect("a write after the dropped commit");
    let landed = db.document_get("t", "in-block").await.expect("get");
    assert!(landed.is_some(), "the dropped commit still lands");

    let mut next = db.begin();
    next.document_put("t", doc("next")).await.expect("next put");
    next.commit().await.expect("next commit");
}
