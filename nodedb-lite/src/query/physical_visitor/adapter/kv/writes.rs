// SPDX-License-Identifier: Apache-2.0
//! Mutating `KvOp` arms: put/insert/delete/increment/CAS/transfer.
//!
//! Every arm runs its write through `kv_ops::sync_capture`, which records
//! the rows it leaves for the sync push to Origin.

use nodedb_physical::physical_plan::{
    KvBatchIntent, KvCounterShape, ReturningSpec, TransferAmount, UpdateValue,
};
use nodedb_types::{QualifiedCollection, RlsWriteCheck};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops;
use crate::query::kv_ops::sync_capture::{KvTouched, record_kv_write};
use crate::storage::engine::StorageEngine;

use super::super::LitePhysicalFut;
use super::super::policy::deny_policy;

pub(super) struct SingleWriteArgs<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub rls_write_check: &'a RlsWriteCheck,
    pub returning: &'a Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

pub(super) struct BatchWriteArgs<'a> {
    pub entries: &'a [(Vec<u8>, Vec<u8>)],
    pub entry_ttls_ms: &'a [u64],
    pub intent: &'a KvBatchIntent,
    pub rls_write_check: &'a RlsWriteCheck,
    pub returning: &'a Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

pub(super) fn put<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    args: SingleWriteArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = collection.as_str().to_owned();
    let entries = vec![(args.key.to_vec(), args.value.to_vec())];
    let ttl_ms = args.ttl_ms;
    let returning = args.returning.clone();
    let filters = args.rls_filters.to_vec();
    let write_check = args.rls_write_check.clone();
    Ok(Box::pin(async move {
        kv_ops::writes::statement::insert(
            engine,
            &collection,
            &entries,
            &[ttl_ms],
            &nodedb_physical::physical_plan::KvBatchIntent::Put,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: &write_check,
                command: "UPSERT",
            },
        )
        .await
    }))
}

pub(super) fn insert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    args: SingleWriteArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = collection.as_str().to_owned();
    let entries = vec![(args.key.to_vec(), args.value.to_vec())];
    let ttl_ms = args.ttl_ms;
    let returning = args.returning.clone();
    let filters = args.rls_filters.to_vec();
    let write_check = args.rls_write_check.clone();
    Ok(Box::pin(async move {
        kv_ops::writes::statement::insert(
            engine,
            &collection,
            &entries,
            &[ttl_ms],
            &nodedb_physical::physical_plan::KvBatchIntent::Insert,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: &write_check,
                command: "INSERT",
            },
        )
        .await
    }))
}

pub(super) fn insert_if_absent<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    value: &[u8],
    ttl_ms: u64,
    returning: &Option<ReturningSpec>,
    rls_filters: &[u8],
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = collection.as_str().to_owned();
    let entries = vec![(key.to_vec(), value.to_vec())];
    let returning = returning.clone();
    let filters = rls_filters.to_vec();
    Ok(Box::pin(async move {
        kv_ops::writes::statement::insert(
            engine,
            &collection,
            &entries,
            &[ttl_ms],
            &nodedb_physical::physical_plan::KvBatchIntent::InsertIfAbsent,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: &RlsWriteCheck::NoPolicyApplies,
                command: "INSERT",
            },
        )
        .await
    }))
}

/// Grouped tail fields of `KvOp::InsertOnConflictUpdate`, kept out of the
/// function signature so it stays under clippy's argument-count lint.
pub(super) struct ConflictUpdateArgs<'a> {
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub zero_ttl: nodedb_physical::physical_plan::KvZeroTtl,
    pub updates: &'a [(String, UpdateValue)],
    pub rls_write_check: &'a RlsWriteCheck,
    pub returning: &'a Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

pub(super) fn insert_on_conflict_update<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    args: ConflictUpdateArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = collection.as_str().to_owned();
    let entries = vec![(key.to_vec(), args.value.to_vec())];
    let intent = nodedb_physical::physical_plan::KvBatchIntent::Merge {
        updates: args.updates.to_vec(),
        rls_write_check: args.rls_write_check.clone(),
        zero_ttls: vec![args.zero_ttl],
    };
    let check = args.rls_write_check.clone();
    let returning = args.returning.clone();
    let filters = args.rls_filters.to_vec();
    let ttl_ms = args.ttl_ms;
    Ok(Box::pin(async move {
        kv_ops::writes::statement::insert(
            engine,
            &collection,
            &entries,
            &[ttl_ms],
            &intent,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: &check,
                command: "UPDATE",
            },
        )
        .await
    }))
}

pub(super) fn delete<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    keys: &[Vec<u8>],
    rls_write_check: &RlsWriteCheck,
    returning: &Option<ReturningSpec>,
    rls_filters: &[u8],
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = collection.as_str().to_owned();
    let keys = keys.to_vec();
    let check = rls_write_check.clone();
    let returning = returning.clone();
    let filters = rls_filters.to_vec();
    Ok(Box::pin(async move {
        kv_ops::writes::statement::modify(
            engine,
            &collection,
            kv_ops::writes::statement::Targets::Keys(keys),
            None,
            true,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: &check,
                command: "DELETE",
            },
        )
        .await
    }))
}

pub(super) fn batch_put<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    args: BatchWriteArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = collection.as_str().to_owned();
    let entries = args.entries.to_vec();
    let entry_ttls_ms = args.entry_ttls_ms.to_vec();
    let intent = args.intent.clone();
    let returning = args.returning.clone();
    let filters = args.rls_filters.to_vec();
    let op_write_check = args.rls_write_check.clone();
    Ok(Box::pin(async move {
        let command = if matches!(intent, KvBatchIntent::Put | KvBatchIntent::Upsert) {
            "UPSERT"
        } else {
            "INSERT"
        };
        let check = match &intent {
            KvBatchIntent::Merge {
                rls_write_check, ..
            } => rls_write_check,
            _ => &op_write_check,
        };
        kv_ops::writes::statement::insert(
            engine,
            &collection,
            &entries,
            &entry_ttls_ms,
            &intent,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: check,
                command,
            },
        )
        .await
    }))
}

pub(super) fn expire<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    ttl_ms: u64,
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::Expire", None, &[], rls_write_check)?;
    let col = collection.clone();
    let k = key.to_vec();
    Ok(Box::pin(async move {
        let touched = one(&col, &k);
        let write = kv_ops::writes::kv_expire(engine, col.as_str(), &k, ttl_ms);
        record_kv_write(engine, touched, write).await
    }))
}

pub(super) fn persist<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::Persist", None, &[], rls_write_check)?;
    let col = collection.clone();
    let k = key.to_vec();
    Ok(Box::pin(async move {
        let touched = one(&col, &k);
        let write = kv_ops::writes::kv_persist(engine, col.as_str(), &k);
        record_kv_write(engine, touched, write).await
    }))
}

pub(super) fn truncate<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    restart_identity: bool,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let col = collection.clone();
    Ok(Box::pin(async move {
        crate::query::txn::truncate::stage::truncate(
            engine,
            None,
            crate::query::txn::truncate::stage::TruncateTarget {
                collection: col.as_str(),
                engine: nodedb_sql::types::query::EngineType::KeyValue,
                #[cfg(feature = "columnar")]
                mode: crate::engine::columnar::TruncateMode::Now,
                restart_identity,
            },
        )
        .await
    }))
}

/// `KvOp::Incr`. `shape` names the row an absent key becomes, as on Origin.
pub(super) fn incr<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    delta: i64,
    ttl_ms: u64,
    shape: &KvCounterShape,
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::Incr", None, &[], rls_write_check)?;
    let col = collection.clone();
    let k = key.to_vec();
    let shape = shape.clone();
    Ok(Box::pin(async move {
        let touched = one(&col, &k);
        let write = kv_ops::writes::kv_incr(engine, col.as_str(), &k, delta, ttl_ms, &shape);
        record_kv_write(engine, touched, write).await
    }))
}

/// `KvOp::IncrFloat`. `delta` is the client's decimal text, added exactly to
/// a raw body, as on Origin.
pub(super) fn incr_float<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    delta: &str,
    shape: &KvCounterShape,
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::IncrFloat", None, &[], rls_write_check)?;
    let col = collection.clone();
    let k = key.to_vec();
    let delta = delta.to_owned();
    let shape = shape.clone();
    Ok(Box::pin(async move {
        let touched = one(&col, &k);
        let write = kv_ops::writes::kv_incr_float(engine, col.as_str(), &k, &delta, &shape);
        record_kv_write(engine, touched, write).await
    }))
}

pub(super) fn cas<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    expected: &[u8],
    new_value: &[u8],
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::Cas", None, &[], rls_write_check)?;
    let col = collection.clone();
    let k = key.to_vec();
    let exp = expected.to_vec();
    let nv = new_value.to_vec();
    Ok(Box::pin(async move {
        let touched = one(&col, &k);
        let write = kv_ops::writes::kv_cas(engine, col.as_str(), &k, &exp, &nv);
        record_kv_write(engine, touched, write).await
    }))
}

pub(super) fn get_set<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    key: &[u8],
    new_value: &[u8],
    rls_filters: &[u8],
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::GetSet", None, &[rls_filters], rls_write_check)?;
    let col = collection.clone();
    let k = key.to_vec();
    let nv = new_value.to_vec();
    Ok(Box::pin(async move {
        let touched = one(&col, &k);
        let write = kv_ops::writes::kv_get_set(engine, col.as_str(), &k, &nv);
        record_kv_write(engine, touched, write).await
    }))
}

/// One `KvOp::FieldSet`: the fields to write and the policy slots the plan
/// carries for them.
pub(super) struct FieldSetArgs<'a> {
    pub collection: &'a QualifiedCollection,
    pub key: &'a [u8],
    pub updates: &'a [(String, UpdateValue)],
    /// SQL `UPDATE` semantics: an absent key writes nothing and counts 0.
    pub if_present: bool,
    pub rls_write_check: &'a RlsWriteCheck,
    pub returning: &'a Option<ReturningSpec>,
    pub rls_filters: &'a [u8],
}

pub(super) fn field_set<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: FieldSetArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let collection = args.collection.as_str().to_owned();
    let keys = vec![args.key.to_vec()];
    let updates = args.updates.to_vec();
    let if_present = args.if_present;
    let check = args.rls_write_check.clone();
    let returning = args.returning.clone();
    let filters = args.rls_filters.to_vec();
    Ok(Box::pin(async move {
        kv_ops::writes::statement::modify(
            engine,
            &collection,
            kv_ops::writes::statement::Targets::Keys(keys),
            Some(&updates),
            if_present,
            crate::query::document_ops::unit::DocumentWriteOptions {
                returning: returning.as_ref(),
                sql_returning: None,
                read_filters: &filters,
                write_check: &check,
                command: "UPDATE",
            },
        )
        .await
    }))
}

pub(super) fn transfer<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &QualifiedCollection,
    source_key: &[u8],
    dest_key: &[u8],
    field: &str,
    amount: TransferAmount,
    rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    deny_policy("KvOp::Transfer", None, &[], rls_write_check)?;
    let col = collection.clone();
    let src = source_key.to_vec();
    let dst = dest_key.to_vec();
    let fld = field.to_owned();
    Ok(Box::pin(async move {
        let touched = vec![
            (col.as_str().to_owned(), src.clone()),
            (col.as_str().to_owned(), dst.clone()),
        ];
        let write = kv_ops::writes::kv_transfer(engine, col.as_str(), &src, &dst, &fld, amount);
        record_kv_write(engine, touched, write).await
    }))
}

pub(super) fn transfer_item<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    source_collection: &QualifiedCollection,
    dest_collection: &QualifiedCollection,
    item_key: &[u8],
    dest_key: &[u8],
    source_rls_write_check: &RlsWriteCheck,
    dest_rls_write_check: &RlsWriteCheck,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    // Source and destination carry independent write gates: an
    // identity may give a row up but not receive it, so both check.
    deny_policy("KvOp::TransferItem", None, &[], source_rls_write_check)?;
    deny_policy("KvOp::TransferItem", None, &[], dest_rls_write_check)?;
    let src_col = source_collection.clone();
    let dst_col = dest_collection.clone();
    let ik = item_key.to_vec();
    let dk = dest_key.to_vec();
    Ok(Box::pin(async move {
        let touched = vec![
            (src_col.as_str().to_owned(), ik.clone()),
            (dst_col.as_str().to_owned(), dk.clone()),
        ];
        let write =
            kv_ops::writes::kv_transfer_item(engine, src_col.as_str(), dst_col.as_str(), &ik, &dk);
        record_kv_write(engine, touched, write).await
    }))
}

/// The single key a point write touches.
fn one(collection: &QualifiedCollection, key: &[u8]) -> Vec<KvTouched> {
    vec![(collection.as_str().to_owned(), key.to_vec())]
}
