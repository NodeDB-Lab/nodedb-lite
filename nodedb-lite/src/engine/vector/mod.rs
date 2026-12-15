// Re-export shared vector engine from nodedb-vector crate.
// Lite uses the base crate without simd/ivf/collection features.
pub use nodedb_vector::distance;
pub use nodedb_vector::hnsw;
pub use nodedb_vector::hnsw as graph;
pub use nodedb_vector::hnsw::build;
pub use nodedb_vector::hnsw::search as hnsw_search;

pub use nodedb_vector::{DistanceMetric, HnswIndex, HnswParams, SearchResult};

pub(crate) mod checkpoint;
pub(crate) mod compact;
mod dirty;
pub mod durable;
pub mod id_map;
pub mod key;
pub(crate) mod load;
pub(crate) mod prepared_source;
mod reconfigure;
pub mod resident;
#[cfg(test)]
pub(crate) use reconfigure::REBUILDS;
pub(crate) use reconfigure::prepare_reconfigured_index;
pub mod row;
pub mod search;
pub mod sidecar;
pub mod spans;
pub mod state;
pub use id_map::{AttachedVectors, IndexIdMap, VectorIdMap};
pub use key::VectorIndexKey;
pub use spans::{IndexSpans, VectorSpans};
pub use state::{RestoredVectorState, VectorState};

#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
pub(crate) mod test_support;

#[cfg(not(target_arch = "wasm32"))]
pub mod pagedb_backing;
#[cfg(not(target_arch = "wasm32"))]
pub mod segment;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod segment_retire;
