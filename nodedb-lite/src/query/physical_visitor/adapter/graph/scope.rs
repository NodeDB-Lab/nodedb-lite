// SPDX-License-Identifier: Apache-2.0
//! The graph a `GraphOp` read walks at its `GraphReadScope`.
//!
//! A live scope walks the live CSR. A scope at a system-time ordinal, or at
//! a valid-time instant, walks a CSR built from the edge history of a
//! bitemporal collection. Lite has no Calvin scheduler and no transaction
//! snapshot, so a cut capped by a cut marker and a `TxnSnapshot` cut answer
//! `Unsupported`.

use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_physical::physical_plan::{ALL_VERSIONS_REFUSED, GraphReadScope, GraphSystemCut};
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::{CsrMap, csr_collections_view, csr_view_for_collection};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::graph_ops::temporal::{self, HistoricalCut};
use crate::storage::engine::StorageEngine;

use super::super::graph_resolve::{resolve_collection_for_nodes, resolve_collection_in_map};

/// The historical cut a read at `scope` walks. `None` walks the live CSR.
///
/// `AllVersions` answers `BadRequest`, as Origin answers it on a graph walk.
pub(super) fn read_cut(
    op: &str,
    scope: &GraphReadScope,
) -> Result<Option<HistoricalCut>, LiteError> {
    if scope.cut_marker != 0 {
        return Err(LiteError::Unsupported {
            detail: format!(
                "{op}: a cut capped by Calvin cut marker {} is a cluster read; Lite has no \
                 Calvin scheduler",
                scope.cut_marker
            ),
        });
    }
    let system_as_of = match scope.system {
        GraphSystemCut::Live => None,
        GraphSystemCut::AtOrdinal(ordinal) => Some(ordinal),
        GraphSystemCut::TxnSnapshot(ordinal) => {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "{op}: a transaction snapshot read at ordinal {ordinal} is not supported \
                     in Lite"
                ),
            });
        }
        GraphSystemCut::AllVersions => {
            return Err(LiteError::BadRequest {
                detail: ALL_VERSIONS_REFUSED.into(),
            });
        }
    };
    if system_as_of.is_none() && scope.valid_at_ms.is_none() {
        return Ok(None);
    }
    Ok(Some(HistoricalCut {
        system_as_of,
        valid_at_ms: scope.valid_at_ms,
    }))
}

/// Refuse a read at a historical cut on an op that reads current state
/// beside the graph.
pub(super) fn require_live(op: &str, scope: &GraphReadScope, why: &str) -> Result<(), LiteError> {
    match read_cut(op, scope)? {
        None => Ok(()),
        Some(_) => Err(LiteError::Unsupported {
            detail: format!("{op} at a bitemporal cut is not supported in Lite: {why}"),
        }),
    }
}

/// The memory scope every graph CSR of the engine charges.
pub(super) fn graph_memory<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> ScopedMemory {
    ScopedMemory::new(
        Arc::clone(&engine.governor),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Graph,
    )
}

/// What a graph read walks: the live CSR or one built at a cut.
pub(super) struct ReadTarget<S> {
    storage: Arc<S>,
    live: CsrMap,
    memory: ScopedMemory,
    collection: Option<String>,
    cut: Option<HistoricalCut>,
    /// The transaction block of the read's statement, whose edge writes a
    /// live read sees.
    block: Option<Arc<crate::query::txn::block::TxnBlock>>,
}

impl<S: StorageEngine> ReadTarget<S> {
    /// The target of `op` over `collection` at `scope`.
    pub(super) fn new(
        engine: &LiteQueryEngine<S>,
        op: &str,
        collection: Option<&QualifiedCollection>,
        scope: &GraphReadScope,
    ) -> Result<Self, LiteError> {
        Ok(Self {
            storage: Arc::clone(&engine.storage),
            live: Arc::clone(&engine.csr),
            memory: graph_memory(engine),
            collection: collection.map(|c| c.as_str().to_owned()),
            cut: read_cut(op, scope)?,
            block: crate::query::txn::scope::scoped_block(),
        })
    }

    /// Resolve the CSR index to walk and the collection name it sits under.
    ///
    /// Live reads without a block overlay route through `csr_view_for_collection`
    /// / `csr_collections_view` so snapshot-pinned queries read `pin.csr()`
    /// without contending on `live`.
    pub(super) async fn resolve(
        &self,
        nodes: &[String],
    ) -> Result<(Option<Arc<CsrIndex>>, String), LiteError> {
        match self.cut {
            None => {
                if let Some(block) = &self.block
                    && let Some(overlay) =
                        crate::query::txn::graph::overlay_map(block, &self.live, &self.memory)?
                {
                    let key = match &self.collection {
                        Some(name) => name.clone(),
                        None => resolve_collection_for_nodes(&overlay, nodes),
                    };
                    let map = overlay.lock().map_err(|_| LiteError::LockPoisoned)?;
                    return Ok((map.get(&key).cloned(), key));
                }
                match &self.collection {
                    Some(name) => Ok((csr_view_for_collection(&self.live, name)?, name.clone())),
                    None => {
                        let map = csr_collections_view(&self.live)?;
                        let key = resolve_collection_in_map(&map, nodes);
                        if !key.is_empty()
                            && let Some(pin) = crate::storage::snapshot_scope::scoped_pin()
                        {
                            pin.check_collection(&key)?;
                        }
                        Ok((map.get(&key).cloned(), key))
                    }
                }
            }
            Some(cut) => {
                let (view, key) = temporal::historical_view(
                    &self.storage,
                    &self.live,
                    &self.memory,
                    self.collection.as_deref(),
                    cut,
                )
                .await?;
                let map = view.lock().map_err(|_| LiteError::LockPoisoned)?;
                Ok((map.get(&key).cloned(), key))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(system: GraphSystemCut, valid_at_ms: Option<i64>, cut_marker: u64) -> GraphReadScope {
        GraphReadScope {
            system,
            valid_at_ms,
            cut_marker,
        }
    }

    #[test]
    fn a_live_scope_walks_the_live_csr() {
        assert_eq!(read_cut("op", &GraphReadScope::default()).unwrap(), None);
    }

    #[test]
    fn an_ordinal_or_a_valid_instant_is_a_historical_cut() {
        assert_eq!(
            read_cut("op", &scope(GraphSystemCut::AtOrdinal(7), None, 0)).unwrap(),
            Some(HistoricalCut {
                system_as_of: Some(7),
                valid_at_ms: None
            })
        );
        assert_eq!(
            read_cut("op", &scope(GraphSystemCut::Live, Some(9), 0)).unwrap(),
            Some(HistoricalCut {
                system_as_of: None,
                valid_at_ms: Some(9)
            })
        );
    }

    #[test]
    fn cluster_and_snapshot_cuts_are_refused() {
        let refused = [
            scope(GraphSystemCut::TxnSnapshot(7), None, 0),
            scope(GraphSystemCut::AtOrdinal(7), None, 3),
        ];
        for s in refused {
            assert!(matches!(
                read_cut("op", &s),
                Err(LiteError::Unsupported { .. })
            ));
        }
        assert!(matches!(
            read_cut("op", &scope(GraphSystemCut::AllVersions, None, 0)),
            Err(LiteError::BadRequest { .. })
        ));
    }
}
