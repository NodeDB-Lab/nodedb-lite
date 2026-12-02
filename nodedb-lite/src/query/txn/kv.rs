// SPDX-License-Identifier: Apache-2.0

//! A block's own KV writes, as its reads see them and its COMMIT persists them.
//!
//! A KV statement inside a block runs with the block in task-local scope.
//! Its writes land in the block's per-collection buffer instead of storage.
//! Its point gets and scans merge that buffer over the published entries.
//! The block's COMMIT prepares the buffer as one part of the block's batch.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_types::{DatabaseId, Namespace, TenantId};

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::{LiteError, TxnError};
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::reads::{decode_value, is_expired, split_kv_key};
use crate::query::kv_ops::source::{KvPublication, engine_source, write_gate};
use crate::storage::engine::{StorageEngine, WriteOp};

use super::block::TxnBlock;
pub(crate) use super::scope::scoped_block;

/// The staged writes of one KV collection of a block.
#[derive(Clone, Default)]
pub(crate) struct StagedKv {
    /// The final value of each written storage key: the stored expiry and
    /// body, or `None` for a delete.
    entries: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// A `TRUNCATE` of the block cleared the collection. COMMIT then drops
    /// its sorted indexes, as a single-statement truncate does.
    truncated: bool,
}

/// User key and body pairs of a KV collection, in key order.
pub(crate) type KvPairs = Vec<(Vec<u8>, Vec<u8>)>;

/// What a block staged for one storage key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StagedState {
    /// The block never wrote the key. Storage answers for it.
    Unstaged,
    /// The block deleted the key, or its staged value expired.
    Deleted,
    /// The block wrote a live value.
    Value {
        /// The expiry deadline stored with the value.
        deadline: u64,
        /// The value body.
        body: Vec<u8>,
    },
}

impl StagedKv {
    /// The staged state of storage key `key`.
    pub(crate) fn live(&self, key: &[u8]) -> Result<StagedState, LiteError> {
        let Some(entry) = self.entries.get(key) else {
            return Ok(StagedState::Unstaged);
        };
        let Some(raw) = entry else {
            return Ok(StagedState::Deleted);
        };
        let (deadline, body) = decode_value(raw).ok_or_else(|| LiteError::Corrupted {
            detail: "a staged KV entry lacks its expiry prefix".into(),
        })?;
        if is_expired(deadline) {
            return Ok(StagedState::Deleted);
        }
        Ok(StagedState::Value {
            deadline,
            body: body.to_vec(),
        })
    }

    /// `published` live entries of the collection, as user key and body in
    /// key order, with the staged writes merged over them.
    ///
    /// Own puts appear, own deletes vanish, and an expired own put is absent.
    pub(crate) fn overlay(&self, published: KvPairs) -> Result<KvPairs, LiteError> {
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = published.into_iter().collect();
        for key in self.entries.keys() {
            let user_key = user_key(key)?;
            match self.live(key)? {
                StagedState::Value { body, .. } => {
                    merged.insert(user_key, body);
                }
                StagedState::Deleted | StagedState::Unstaged => {
                    merged.remove(&user_key);
                }
            }
        }
        Ok(merged.into_iter().collect())
    }

    /// The number of keys the block wrote.
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Stage a truncate: every key of `published` and every key the block
    /// wrote becomes a delete.
    pub(crate) fn truncate(&mut self, published: Vec<Vec<u8>>) {
        for key in published {
            self.entries.insert(key, None);
        }
        for value in self.entries.values_mut() {
            *value = None;
        }
        self.truncated = true;
    }

    /// The storage keys of every live entry the block staged, with its body.
    pub(crate) fn live_entries(&self) -> Result<KvPairs, LiteError> {
        let mut live = Vec::new();
        for key in self.entries.keys() {
            if let StagedState::Value { body, .. } = self.live(key)? {
                live.push((key.clone(), body));
            }
        }
        Ok(live)
    }

    /// The staged stored value of storage key `key`: `Some(None)` for a
    /// delete. `None` when the block never wrote the key.
    pub(crate) fn raw(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        self.entries.get(key).cloned()
    }

    /// The storage writes of every key the block wrote, in key order.
    pub(crate) fn writes(&self) -> Vec<WriteOp> {
        entry_writes(self.entries.clone())
    }
}

/// The user key of storage key `key`.
fn user_key(key: &[u8]) -> Result<Vec<u8>, LiteError> {
    split_kv_key(key)
        .map(|(_, user)| user.to_vec())
        .ok_or_else(|| LiteError::Corrupted {
            detail: format!("staged KV key {key:?} lacks a collection separator"),
        })
}

impl TxnBlock {
    /// Stage `writes`, the KV writes of one statement, in write order.
    pub(crate) fn stage_kv(&self, writes: Vec<WriteOp>) -> Result<(), LiteError> {
        let mut state = self.state()?;
        for write in writes {
            let (key, value) = match write {
                WriteOp::Put {
                    ns: Namespace::Kv,
                    key,
                    value,
                } => (key, Some(value)),
                WriteOp::Delete {
                    ns: Namespace::Kv,
                    key,
                } => (key, None),
                other => {
                    return Err(LiteError::BadRequest {
                        detail: format!("a KV statement staged a non-KV write: {other:?}"),
                    });
                }
            };
            let collection = split_kv_key(&key)
                .map(|(collection, _)| collection.to_owned())
                .ok_or_else(|| LiteError::Corrupted {
                    detail: format!("KV write key {key:?} lacks a collection separator"),
                })?;
            state
                .kv
                .entry(collection)
                .or_default()
                .entries
                .insert(key, value);
        }
        Ok(())
    }

    /// The staged writes of KV collection `collection`. `None` when the
    /// block never wrote it.
    pub(crate) fn kv_staged(&self, collection: &str) -> Result<Option<StagedKv>, LiteError> {
        Ok(self.state()?.kv.get(collection).cloned())
    }
}

/// Stage `writes`, one KV statement's writes, into `block`, then refuse the
/// statement when a unique index forbids a row the block now holds.
///
/// The check plans the index entries of every key the block wrote in each
/// collection the statement touched. A conflict among them, or with a
/// published row the block left alone, fails this statement, as Origin's
/// per-statement check does. Nothing it plans is kept.
pub(crate) async fn stage_statement<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &TxnBlock,
    writes: Vec<WriteOp>,
) -> Result<(), LiteError> {
    let mut touched: Vec<String> = writes
        .iter()
        .filter_map(|write| match write {
            WriteOp::Put { key, .. } | WriteOp::Delete { key, .. } => {
                split_kv_key(key).map(|(collection, _)| collection.to_owned())
            }
        })
        .collect();
    touched.sort();
    touched.dedup();
    block.stage_kv(writes)?;
    let indexed: Vec<String> = touched
        .into_iter()
        .filter(|collection| {
            engine
                .indexes
                .has_defs(collection, crate::index::IndexEngine::KeyValue)
        })
        .collect();
    if indexed.is_empty() {
        return Ok(());
    }
    let mut state = block.state()?;
    // Unique checks run under the index row lock, as at COMMIT.
    state.hold_index_rows(engine).await;
    for collection in indexed {
        let Some(staged) = state.kv.get(&collection) else {
            continue;
        };
        let writes = entry_writes(staged.entries.clone());
        let images = crate::query::kv_ops::indexes::kv_images(&writes, &engine.indexes)?;
        let storage = Arc::clone(&engine.storage);
        engine
            .indexes
            .prepare_durable_rows(
                crate::index::IndexEngine::KeyValue,
                writes,
                images,
                |collection, id| {
                    let storage = Arc::clone(&storage);
                    async move {
                        crate::query::kv_ops::indexes::kv_row_by_doc_id(&*storage, &collection, &id)
                            .await
                    }
                },
            )
            .await
            .map(drop)?;
    }
    Ok(())
}

/// The staged state of storage key `key` in the scoped block. `Unstaged`
/// outside a block, or when the block never wrote the key.
pub(crate) fn scoped_live(key: &[u8]) -> Result<StagedState, LiteError> {
    let Some(block) = scoped_block() else {
        return Ok(StagedState::Unstaged);
    };
    let Some((collection, _)) = split_kv_key(key) else {
        return Ok(StagedState::Unstaged);
    };
    match block.kv_staged(collection)? {
        Some(staged) => staged.live(key),
        None => Ok(StagedState::Unstaged),
    }
}

/// Refuse a KV write that reached storage directly inside a block.
///
/// Only the SQL KV statements read the block's staged entries, so only they
/// stage. Any other KV operation would commit outside the block.
pub(crate) fn refuse_unstaged(operation: &str) -> Result<(), LiteError> {
    if scoped_block().is_some() {
        return Err(TxnError::NotInTransactionBlock {
            statement: format!("the KV operation {operation}"),
        }
        .into());
    }
    Ok(())
}

/// The storage writes of `entries`, in key order.
fn entry_writes(entries: BTreeMap<Vec<u8>, Option<Vec<u8>>>) -> Vec<WriteOp> {
    entries
        .into_iter()
        .map(|(key, value)| match value {
            Some(value) => WriteOp::Put {
                ns: Namespace::Kv,
                key,
                value,
            },
            None => WriteOp::Delete {
                ns: Namespace::Kv,
                key,
            },
        })
        .collect()
}

/// The owned commits of every staged KV write of a block. Empty when the
/// block wrote no KV key.
///
/// A truncated collection prepares on its own, so its sorted indexes drop
/// as a single-statement truncate drops them. Every other collection shares
/// one part.
///
/// The block holds the write-order lock, the DDL guard and the index row
/// lock. The source gate comes last, as every KV commit takes it after the
/// write-order lock. The first part holds it for the whole batch.
pub(crate) async fn prepare_kv_commit<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    staged: BTreeMap<String, StagedKv>,
) -> Result<Vec<OwnedSourceCommit<S, KvPublication>>, LiteError> {
    let mut parts: Vec<(Option<String>, Vec<WriteOp>)> = Vec::new();
    let mut shared = Vec::new();
    for (collection, kv) in staged {
        let StagedKv { entries, truncated } = kv;
        if truncated {
            parts.push((Some(collection), entry_writes(entries)));
        } else {
            shared.extend(entry_writes(entries));
        }
    }
    if !shared.is_empty() {
        parts.push((None, shared));
    }
    let mut commits = Vec::with_capacity(parts.len());
    let mut gate = None;
    for (truncate, writes) in parts {
        if writes.is_empty() && truncate.is_none() {
            continue;
        }
        if gate.is_none() {
            gate = Some(write_gate(&engine.kv_local, &engine.fts_state.commits).await?);
        }
        commits.push(prepare_part(engine, permit, writes, truncate.as_deref()).await?);
    }
    if let (Some(gate), Some(first)) = (gate, commits.first_mut()) {
        first.retained_guards.push(Box::new(gate));
    }
    Ok(commits)
}

/// The owned commit of one part of a block's KV writes. `truncate` names
/// the collection whose sorted indexes the part drops.
async fn prepare_part<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    writes: Vec<WriteOp>,
    truncate: Option<&str>,
) -> Result<OwnedSourceCommit<S, KvPublication>, LiteError> {
    let prepared = engine_source(engine)
        .prepare_locked(writes, truncate, false, 0)
        .await?;
    if !Arc::ptr_eq(&prepared.registry, &engine.fts_state.commits) {
        return Err(LiteError::BadRequest {
            detail: "a staged KV commit belongs to another engine. Commit it on its own engine"
                .into(),
        });
    }
    Ok(OwnedSourceCommit {
        storage: prepared.storage,
        publication: Some(prepared.publication),
        retained_guards: Vec::new(),
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: prepared
            .queues
            .into_iter()
            .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native)
            .collect(),
        crdt: Arc::clone(&engine.crdt),
        fts: Arc::clone(&engine.fts_state),
        indexes: Arc::clone(&engine.indexes),
        sparse: Arc::clone(&engine.sparse_state),
        units: Vec::new(),
        prerequisite_memory: Some(nodedb_mem::ScopedMemory::new(
            Arc::clone(&engine.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            nodedb_mem::EngineId::Crdt,
        )),
        derived: Vec::new(),
        writes: prepared.writes,
        permit: permit.clone(),
        guards: Vec::new(),
        finalizer: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::kv_ops::reads::{encode_value, kv_key};

    fn staged() -> StagedKv {
        let mut staged = StagedKv::default();
        staged
            .entries
            .insert(kv_key("kv", b"b"), Some(encode_value(0, b"own")));
        staged.entries.insert(kv_key("kv", b"c"), None);
        staged
            .entries
            .insert(kv_key("kv", b"d"), Some(encode_value(1, b"expired")));
        staged
    }

    #[test]
    fn own_puts_replace_and_own_deletes_vanish() {
        let published = vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
        ];
        let merged = staged().overlay(published).expect("overlay");
        assert_eq!(
            merged,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"own".to_vec())
            ]
        );
    }

    #[test]
    fn a_point_read_sees_the_staged_state() {
        let staged = staged();
        assert_eq!(
            staged.live(&kv_key("kv", b"b")).expect("live"),
            StagedState::Value {
                deadline: 0,
                body: b"own".to_vec()
            }
        );
        assert_eq!(
            staged.live(&kv_key("kv", b"c")).expect("live"),
            StagedState::Deleted
        );
        assert_eq!(
            staged.live(&kv_key("kv", b"d")).expect("live"),
            StagedState::Deleted
        );
        assert_eq!(
            staged.live(&kv_key("kv", b"z")).expect("live"),
            StagedState::Unstaged
        );
        assert_eq!(
            scoped_live(&kv_key("kv", b"b")).expect("unscoped"),
            StagedState::Unstaged
        );
    }
}
