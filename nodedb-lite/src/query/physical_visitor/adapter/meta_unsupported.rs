// SPDX-License-Identifier: Apache-2.0
//! `MetaOp` arms with no single-node Lite execution path.
//!
//! Lite's own plan converter never builds these ops. Each one answers
//! `LiteError::Unsupported` if a plan carries it.

use nodedb_types::QualifiedCollection;

use crate::error::LiteError;

/// The refusal of a cluster-only `MetaOp` that `what` describes.
fn cluster_only(op: &str, what: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!("MetaOp::{op} {what}; unsupported on the single-node Lite engine"),
    }
}

/// A tenant purge runs on each data group's log, scoped to the group's
/// vShards. Lite has no data group to scope it to.
pub(super) fn purge_tenant(tenant_id: u64) -> LiteError {
    cluster_only(
        "PurgeTenant",
        &format!("purges tenant {tenant_id} on one data group's vShards"),
    )
}

/// A tenant purge reads this from every core before it runs.
pub(super) fn list_tenant_collections(tenant_id: u64) -> LiteError {
    cluster_only(
        "ListTenantCollections",
        &format!("lists tenant {tenant_id}'s stored collections for a data-group purge"),
    )
}

pub(super) fn purge_departed_vshards() -> LiteError {
    cluster_only(
        "PurgeDepartedVShards",
        "removes the rows of vShards another node now serves",
    )
}

/// Lite hides an expired KV row on read and compacts it locally. It has no
/// expiry wheel and no leader that proposes a reap.
pub(super) fn kv_due_expiries() -> LiteError {
    cluster_only(
        "KvDueExpiries",
        "hands a data-group leader the KV expiries it proposes to reap",
    )
}

pub(super) fn refresh_graph_count() -> LiteError {
    cluster_only(
        "RefreshGraphCount",
        "counts this core's share of the graph gauges over the hosted vShards",
    )
}

pub(super) fn query_storage_bytes() -> LiteError {
    cluster_only(
        "QueryStorageBytes",
        "sums stored bytes per led vShard for the storage sampler",
    )
}

// The transaction overlay ops address the Origin Data Plane's per-core
// `TxnOverlay`, which buffers not-yet-durable writes per shard core. Lite
// runs a transaction against its one local store and has no overlay.

pub(super) fn stage_write() -> LiteError {
    cluster_only(
        "StageWrite",
        "targets the Data Plane per-core transaction overlay",
    )
}

pub(super) fn drop_txn_overlay() -> LiteError {
    cluster_only(
        "DropTxnOverlay",
        "releases a Data Plane per-core transaction overlay",
    )
}

pub(super) fn mark_savepoint() -> LiteError {
    cluster_only(
        "MarkSavepoint",
        "marks the Data Plane per-core overlay undo journals",
    )
}

pub(super) fn rollback_to_savepoint() -> LiteError {
    cluster_only(
        "RollbackToSavepoint",
        "replays Data Plane per-core overlay undo journals",
    )
}

pub(super) fn resolve_txn_part() -> LiteError {
    cluster_only(
        "ResolveTxnPart",
        "folds staged Data Plane write plans into one redo record, one part at a time",
    )
}

pub(super) fn read_redo_stream_page() -> LiteError {
    cluster_only(
        "ReadRedoStreamPage",
        "reads a committed chunked redo back from the node's WAL",
    )
}

pub(super) fn apply_transaction_redo() -> LiteError {
    cluster_only(
        "ApplyTransactionRedo",
        "installs a committed redo record from a vShard's data-group log",
    )
}

/// Calvin sequences transactions across a replicated log. Lite has no
/// sequencer, Raft group, or cross-core write-version registry. `op` names
/// the Calvin op.
pub(super) fn calvin(op: &str) -> LiteError {
    cluster_only(op, "is a deterministic-scheduler op")
}

pub(super) fn verify_hash_chain() -> LiteError {
    cluster_only("VerifyHashChain", "checks a Data Plane audit hash chain")
}

/// Origin's version cleanup pass sends this to every Data Plane core. Lite
/// runs its own version purge from `NodeDbLite::flush`, at each
/// collection's horizon.
pub(super) fn purge_versions_below(horizon: i64) -> LiteError {
    LiteError::Unsupported {
        detail: format!(
            "PurgeVersionsBelow at ordinal {horizon} is one round of Origin's cluster \
             version cleanup; Lite purges versions from its own flush pass"
        ),
    }
}

pub(super) fn restore_redo() -> LiteError {
    cluster_only(
        "RestoreRedo",
        "reinstalls a cluster transaction redo record",
    )
}

/// Origin's sync session sends it to consume the sequence of a frame it
/// refused. Lite runs no sync gate for another producer's frames.
pub(super) fn sync_refuse(collection: &QualifiedCollection) -> LiteError {
    cluster_only(
        "SyncRefuse",
        &format!(
            "consumes the sequence of a sync frame Origin refused on '{}'",
            collection.as_str()
        ),
    )
}
