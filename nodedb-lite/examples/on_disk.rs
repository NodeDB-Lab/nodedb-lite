// SPDX-License-Identifier: Apache-2.0

//! Open an encrypted store on disk, write a document, close, reopen, read it.
//!
//! Run: `cargo run -p nodedb-lite --example on_disk --no-default-features`

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite};
use nodedb_types::document::Document;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("notes.store");

    // A real application reads this key from the OS key store.
    let key = [0x42_u8; 32];

    let db = NodeDbLite::open_at_path(&path, Encryption::RawKey(key)).await?;
    db.execute_sql("CREATE COLLECTION notes", &[]).await?;
    let mut doc = Document::new("n1");
    doc.set("title", "Hello".into());
    db.document_put("notes", doc).await?;
    // Document writes are buffered. flush() makes them durable.
    db.flush().await?;
    db.shutdown().await;
    drop(db);

    let db = NodeDbLite::open_at_path(&path, Encryption::RawKey(key)).await?;
    let doc = db.document_get("notes", "n1").await?;
    let title = doc.as_ref().and_then(|d| d.get("title"));
    println!("title after reopen: {title:?}");
    db.shutdown().await;
    Ok(())
}
