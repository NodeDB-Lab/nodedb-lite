use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::htap::HtapBridge;
use crate::engine::sparse_vector::SparseVectorState;
use crate::engine::strict::StrictEngine;
use crate::engine::vector::VectorState;
use crate::nodedb::KvLocalState;

use super::engine::{LiteQueryEngine, LiteQueryEngineParams};

/// Build a real governor for tests, with a ceiling covering every engine's limit.
///
/// `nodedb_mem` requires `global_ceiling >= sum(engine_limits)`, so the
/// per-engine limit is `usize::MAX / EngineId::ALL.len()` to avoid overflow.
pub(crate) fn test_governor() -> Arc<nodedb_mem::MemoryGovernor> {
    let per_engine = usize::MAX / nodedb_mem::EngineId::ALL.len();
    Arc::new(
        nodedb_mem::MemoryGovernor::new(nodedb_mem::GovernorConfig {
            global_ceiling: per_engine * nodedb_mem::EngineId::ALL.len(),
            engine_limits: nodedb_mem::EngineLimits::uniform(per_engine),
        })
        .expect("test governor"),
    )
}

/// Build a `ScopedMemory` handle from a test governor for `engine`.
pub(crate) fn test_scoped_memory(
    governor: &Arc<nodedb_mem::MemoryGovernor>,
    engine: nodedb_mem::EngineId,
) -> nodedb_mem::ScopedMemory {
    nodedb_mem::ScopedMemory::new(
        Arc::clone(governor),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        engine,
    )
}

/// Build an in-memory `LiteQueryEngine` with every engine state wired up.
pub(crate) async fn test_engine() -> LiteQueryEngine<crate::PagedbStorageMem> {
    use crate::engine::array::engine::ArrayEngineState;
    use crate::engine::spatial::SpatialIndexManager;

    let storage = Arc::new(
        crate::PagedbStorageMem::open_in_memory()
            .await
            .expect("in-memory pagedb"),
    );
    let crdt = Arc::new(Mutex::new(CrdtEngine::new(1).expect("crdt")));
    let governor = test_governor();
    let strict = Arc::new(StrictEngine::new(Arc::clone(&storage)));
    let fts_state = Arc::new(FtsState::new(Arc::clone(&governor)));
    let columnar = Arc::new(ColumnarEngine::new_with_commits(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        Arc::clone(&fts_state.commits),
    ));
    let htap = Arc::new(HtapBridge::new());
    let timeseries = Arc::new(Mutex::new(
        crate::engine::timeseries::engine::TimeseriesEngine::new(),
    ));
    let vector_state = Arc::new(VectorState::new(
        Arc::clone(&storage),
        100,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
    ));
    let array_state = Arc::new(tokio::sync::Mutex::new(
        ArrayEngineState::open(&storage).await.expect("array"),
    ));
    let spatial = Arc::new(Mutex::new(SpatialIndexManager::new(test_scoped_memory(
        &governor,
        nodedb_mem::EngineId::Spatial,
    ))));
    LiteQueryEngine::new(LiteQueryEngineParams {
        crdt,
        strict,
        columnar,
        htap,
        storage,
        timeseries,
        vector_state,
        array_state,
        fts_state,
        sparse_state: Arc::new(SparseVectorState::new()),
        spatial,
        csr: Arc::new(Mutex::new(HashMap::new())),
        governor,
        kv_local: test_kv_local(),
    })
}

/// A KV write buffer and cache for engines built outside `NodeDbLite`.
pub(crate) fn test_kv_local() -> Arc<KvLocalState> {
    Arc::new(KvLocalState::new(
        std::num::NonZeroUsize::new(64).expect("non-zero"),
    ))
}
