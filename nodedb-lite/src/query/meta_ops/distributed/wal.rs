// SPDX-License-Identifier: Apache-2.0
//! WalAppend handler for Lite.
//!
//! On Origin, WalAppend is the Raft-durable commit path that assigns a
//! cluster-wide LSN. On Lite the same semantics — durability + monotonic
//! ordering — are satisfied by the KV store's transactional commit combined with an
//! atomic LSN counter persisted in the Meta namespace.

use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Key under which the next available WAL LSN is stored in Namespace::Meta.
const WAL_LSN_KEY: &[u8] = b"__lite_wal_lsn__";

/// One store's WAL LSN allocator.
///
/// Each store owns one, so two stores in one process keep separate counters.
/// The lock spans the counter read and the commit, so concurrent appends commit
/// in LSN order and the persisted counter never moves backwards.
#[derive(Default)]
pub struct WalLsn {
    /// The next LSN to hand out, loaded from storage on first use.
    next: tokio::sync::Mutex<Option<u64>>,
}

impl WalLsn {
    pub fn new() -> Self {
        Self::default()
    }
}

async fn load_next_lsn<S: StorageEngine>(storage: &Arc<S>) -> Result<u64, LiteError> {
    let Some(bytes) = storage.get(Namespace::Meta, WAL_LSN_KEY).await? else {
        return Ok(0);
    };
    let arr: [u8; 8] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| LiteError::Storage {
            detail: format!(
                "stored WAL LSN counter `__lite_wal_lsn__` is {} bytes, expected 8; the store's meta namespace is damaged",
                bytes.len()
            ),
        })?;
    Ok(u64::from_le_bytes(arr))
}

/// Handle a `MetaOp::WalAppend`.
///
/// Assigns the store's next LSN and commits the payload (keyed
/// `b"wal:" + lsn` as 8 LE bytes) together with the advanced counter in one
/// storage transaction. Returns the assigned LSN as `Value::Integer`.
pub async fn handle_wal_append<S: StorageEngine>(
    storage: &Arc<S>,
    wal_lsn: &WalLsn,
    payload: &[u8],
) -> Result<QueryResult, LiteError> {
    let mut next = wal_lsn.next.lock().await;
    let lsn = match *next {
        Some(lsn) => lsn,
        None => load_next_lsn(storage).await?,
    };
    let advanced = lsn.checked_add(1).ok_or_else(|| LiteError::Storage {
        detail: "WAL LSN counter reached u64::MAX; no LSN is left to assign".into(),
    })?;
    let mut key = Vec::with_capacity(12);
    key.extend_from_slice(b"wal:");
    key.extend_from_slice(&lsn.to_le_bytes());
    storage
        .batch_write(&[
            WriteOp::Put {
                ns: Namespace::Meta,
                key,
                value: payload.to_vec(),
            },
            WriteOp::Put {
                ns: Namespace::Meta,
                key: WAL_LSN_KEY.to_vec(),
                value: advanced.to_le_bytes().to_vec(),
            },
        ])
        .await?;
    *next = Some(advanced);
    let lsn = i64::try_from(lsn).map_err(|_| LiteError::Storage {
        detail: format!("WAL LSN {lsn} does not fit the i64 result column"),
    })?;
    Ok(QueryResult {
        columns: vec!["lsn".into()],
        rows: vec![vec![Value::Integer(lsn)]],
        rows_affected: 0,
        command: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use std::sync::Arc;

    fn lsn_of(r: &QueryResult) -> i64 {
        match &r.rows[0][0] {
            Value::Integer(n) => *n,
            other => panic!("expected integer lsn, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn wal_append_assigns_monotonic_lsn() {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let wal_lsn = WalLsn::new();
        let lsn1 = lsn_of(&handle_wal_append(&storage, &wal_lsn, b"op1").await.unwrap());
        let lsn2 = lsn_of(&handle_wal_append(&storage, &wal_lsn, b"op2").await.unwrap());
        assert_eq!(lsn1, 0);
        assert_eq!(lsn2, 1);
    }

    #[tokio::test]
    async fn two_stores_keep_separate_counters() {
        let a = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let b = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let (lsn_a, lsn_b) = (WalLsn::new(), WalLsn::new());
        for _ in 0..3 {
            handle_wal_append(&a, &lsn_a, b"a").await.unwrap();
        }
        let first_b = lsn_of(&handle_wal_append(&b, &lsn_b, b"b").await.unwrap());
        assert_eq!(first_b, 0, "a second store starts its own LSN sequence");
    }

    #[tokio::test]
    async fn counter_resumes_from_storage() {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        {
            let wal_lsn = WalLsn::new();
            handle_wal_append(&storage, &wal_lsn, b"op1").await.unwrap();
            handle_wal_append(&storage, &wal_lsn, b"op2").await.unwrap();
        }
        let reopened = WalLsn::new();
        let lsn = lsn_of(
            &handle_wal_append(&storage, &reopened, b"op3")
                .await
                .unwrap(),
        );
        assert_eq!(lsn, 2);
        let stored = storage
            .get(Namespace::Meta, b"wal:\x02\0\0\0\0\0\0\0")
            .await
            .unwrap();
        assert_eq!(stored.as_deref(), Some(b"op3".as_slice()));
    }

    #[tokio::test]
    async fn damaged_counter_is_an_error() {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        storage
            .put(Namespace::Meta, WAL_LSN_KEY, b"bad")
            .await
            .unwrap();
        let err = handle_wal_append(&storage, &WalLsn::new(), b"op")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("__lite_wal_lsn__"), "{err}");
    }
}
