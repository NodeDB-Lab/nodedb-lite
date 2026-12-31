// SPDX-License-Identifier: Apache-2.0

//! Post-open finalization: rebuild derived state and start background tasks.

use std::sync::Arc;

use nodedb_types::error::NodeDbResult;

use crate::config::LiteConfig;
use crate::nodedb::core::types::NodeDbLite;
use crate::storage::access::StoreAccess;
use crate::storage::engine::StorageEngine;

use super::post_open::PostOpenFlags;
use super::restore::ReplayedRows;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Run post-open index rebuilds and start configured background tasks
    /// (auto-flush, auto-compact, KV TTL sweep) for writable databases.
    ///
    /// A read-only database starts no background tasks and refuses all writes.
    pub(super) async fn finalize_open(
        self,
        replayed_rows: &ReplayedRows,
        flags: PostOpenFlags,
        config: &LiteConfig,
        access: StoreAccess,
    ) -> NodeDbResult<Arc<Self>> {
        self.run_post_open_rebuilds(replayed_rows, flags, access)
            .await?;

        let db = Arc::new(self);
        if access.persists() {
            db.start_auto_flush(config.auto_flush_ms);
            db.start_auto_compact(config.auto_compact_ms);
            db.start_kv_ttl_sweep(config.kv_ttl_sweep_ms);
        } else {
            db.fts_state.commits.refuse_writes();
        }
        Ok(db)
    }
}
