// SPDX-License-Identifier: Apache-2.0

//! Read-only open-time refusal when an existing store holds data for an engine
//! compiled out of this build. Never creates namespaces or writes bytes.

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::nodedb::core::types::{META_CSR_COLLECTIONS, META_CSR_LEGACY, META_HNSW_COLLECTIONS};
use crate::storage::engine::StorageEngine;

struct EngineCheck {
    engine: &'static str,
    feature: &'static str,
    namespaces: &'static [Namespace],
    meta_keys: &'static [&'static [u8]],
    meta_prefixes: &'static [&'static [u8]],
}

const CHECK_VECTOR: EngineCheck = EngineCheck {
    engine: "vector",
    feature: "vector",
    namespaces: &[
        Namespace::Vector,
        Namespace::VectorInsertPending,
        Namespace::VectorDeletePending,
    ],
    meta_keys: &[META_HNSW_COLLECTIONS],
    meta_prefixes: &[],
};

const CHECK_FTS: EngineCheck = EngineCheck {
    engine: "fts",
    feature: "fts",
    namespaces: &[
        Namespace::Fts,
        Namespace::FtsIndexPending,
        Namespace::FtsDeletePending,
    ],
    meta_keys: &[],
    meta_prefixes: &[b"search_declaration:"],
};

const CHECK_GRAPH: EngineCheck = EngineCheck {
    engine: "graph",
    feature: "graph",
    namespaces: &[Namespace::Graph, Namespace::GraphHistory],
    meta_keys: &[META_CSR_COLLECTIONS, META_CSR_LEGACY],
    meta_prefixes: &[b"graph_bitemporal:"],
};

const CHECK_SPATIAL: EngineCheck = EngineCheck {
    engine: "spatial",
    feature: "spatial",
    namespaces: &[
        Namespace::Spatial,
        Namespace::SpatialInsertPending,
        Namespace::SpatialDeletePending,
    ],
    meta_keys: &[],
    meta_prefixes: &[],
};

const CHECK_COLUMNAR: EngineCheck = EngineCheck {
    engine: "columnar",
    feature: "columnar",
    namespaces: &[Namespace::Columnar, Namespace::ColumnarPending],
    meta_keys: &[b"meta:columnar_collections"],
    meta_prefixes: &[b"columnar_schema:"],
};

const CHECK_ARRAY: EngineCheck = EngineCheck {
    engine: "array",
    feature: "array",
    namespaces: &[
        Namespace::Array,
        Namespace::ArrayOpLog,
        Namespace::ArrayDelta,
    ],
    meta_keys: &[],
    meta_prefixes: &[],
};

async fn has_engine_data<S: StorageEngine>(
    storage: &S,
    check: &EngineCheck,
) -> Result<bool, LiteError> {
    for &ns in check.namespaces {
        if storage.count(ns).await? > 0 {
            return Ok(true);
        }
    }
    for &key in check.meta_keys {
        if storage.get(Namespace::Meta, key).await?.is_some() {
            return Ok(true);
        }
    }
    for &prefix in check.meta_prefixes {
        let scan = storage
            .scan_prefix_from_budgeted(Namespace::Meta, prefix, None, 1, usize::MAX)
            .await?;
        if !scan.entries.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn refuse_if_present<S: StorageEngine>(
    storage: &S,
    check: &EngineCheck,
) -> Result<(), LiteError> {
    if has_engine_data(storage, check).await? {
        return Err(LiteError::EngineNotCompiled {
            engine: check.engine,
            feature: check.feature,
        });
    }
    Ok(())
}

/// Refuse opening a store that holds data for any engine feature compiled out
/// of this build. Strictly read-only: calls only `storage.count` and
/// `storage.get`.
pub(super) async fn check_compiled_engines<S: StorageEngine>(storage: &S) -> Result<(), LiteError> {
    #[cfg(not(feature = "vector"))]
    refuse_if_present(storage, &CHECK_VECTOR).await?;

    #[cfg(not(feature = "fts"))]
    refuse_if_present(storage, &CHECK_FTS).await?;

    #[cfg(not(feature = "graph"))]
    refuse_if_present(storage, &CHECK_GRAPH).await?;

    #[cfg(not(feature = "spatial"))]
    refuse_if_present(storage, &CHECK_SPATIAL).await?;

    #[cfg(not(feature = "columnar"))]
    refuse_if_present(storage, &CHECK_COLUMNAR).await?;

    #[cfg(not(feature = "array"))]
    refuse_if_present(storage, &CHECK_ARRAY).await?;

    let _ = (
        storage,
        &CHECK_VECTOR,
        &CHECK_FTS,
        &CHECK_GRAPH,
        &CHECK_SPATIAL,
        &CHECK_COLUMNAR,
        &CHECK_ARRAY,
        refuse_if_present::<S>,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::ErrorCode;
    use nodedb_types::error::NodeDbError;

    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[tokio::test]
    async fn empty_store_has_no_engine_data() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        for check in [
            CHECK_VECTOR,
            CHECK_FTS,
            CHECK_GRAPH,
            CHECK_SPATIAL,
            CHECK_COLUMNAR,
            CHECK_ARRAY,
        ] {
            assert!(!has_engine_data(&storage, &check).await.unwrap());
            refuse_if_present(&storage, &check).await.unwrap();
        }
        check_compiled_engines(&storage).await.unwrap();
    }

    #[tokio::test]
    async fn refuses_each_engine_on_namespace_or_meta_presence() {
        let cases: &[(Namespace, &[u8], &EngineCheck)] = &[
            (Namespace::Vector, b"hnsw:c", &CHECK_VECTOR),
            (Namespace::Meta, META_HNSW_COLLECTIONS, &CHECK_VECTOR),
            (Namespace::Fts, b"fts:c", &CHECK_FTS),
            (Namespace::Meta, b"search_declaration:c", &CHECK_FTS),
            (Namespace::Graph, b"csr:g", &CHECK_GRAPH),
            (Namespace::GraphHistory, b"g:1", &CHECK_GRAPH),
            (Namespace::Meta, META_CSR_COLLECTIONS, &CHECK_GRAPH),
            (Namespace::Meta, META_CSR_LEGACY, &CHECK_GRAPH),
            (Namespace::Meta, b"graph_bitemporal:g", &CHECK_GRAPH),
            (Namespace::Spatial, b"sp:c", &CHECK_SPATIAL),
            (Namespace::Columnar, b"col:c", &CHECK_COLUMNAR),
            (
                Namespace::Meta,
                b"meta:columnar_collections",
                &CHECK_COLUMNAR,
            ),
            (Namespace::Meta, b"columnar_schema:c", &CHECK_COLUMNAR),
            (Namespace::Array, b"arr:a", &CHECK_ARRAY),
            (Namespace::ArrayOpLog, b"op:1", &CHECK_ARRAY),
            (Namespace::ArrayDelta, b"d:1", &CHECK_ARRAY),
        ];
        for &(ns, key, check) in cases {
            let storage = PagedbStorageMem::open_in_memory().await.unwrap();
            storage.put(ns, key, b"1").await.unwrap();
            let err = refuse_if_present(&storage, check).await.unwrap_err();
            assert!(
                matches!(
                    err,
                    LiteError::EngineNotCompiled { engine, feature }
                    if engine == check.engine && feature == check.feature
                ),
                "unexpected error for {}: {err:?}",
                check.engine
            );
            let wire: NodeDbError = err.into();
            assert_eq!(wire.code(), ErrorCode::SQL_NOT_ENABLED);
            assert!(wire.message().contains(check.feature), "{wire}");
        }
    }
}
