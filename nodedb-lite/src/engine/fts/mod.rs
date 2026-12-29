#[cfg(feature = "fts")]
pub mod analyzer;
#[cfg(feature = "fts")]
pub(crate) mod catalog;
#[cfg(feature = "fts")]
pub mod checkpoint;
// A sync purge drops a collection's text, and wasm32 builds have no sync client.
#[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
pub(crate) mod collection_drop;
pub(crate) mod coordinator;
pub(crate) mod critical;
#[cfg(feature = "fts")]
pub mod key;
#[cfg(feature = "fts")]
pub(crate) mod maintain;
#[cfg(feature = "fts")]
pub mod manager;
pub(crate) mod ordinal_admission;
#[cfg(feature = "fts")]
pub(crate) mod rebuild;
#[cfg(feature = "fts")]
pub mod search;
pub mod state;
pub(crate) mod writer_owner;

#[cfg(feature = "fts")]
pub use key::FtsIndexKey;
#[cfg(feature = "fts")]
pub use manager::FtsCollectionManager;
#[cfg(feature = "fts")]
pub(crate) use search::{
    TextSearchRequest, run_text_search, run_text_search_at, run_text_search_staged,
};
pub use state::FtsState;
#[cfg(feature = "fts")]
pub use state::LiteFtsIndex;

// Re-export types callers need.
#[cfg(feature = "fts")]
pub use nodedb_fts::FtsIndex;
#[cfg(feature = "fts")]
pub use nodedb_fts::backend::FtsBackend;
#[cfg(feature = "fts")]
pub use nodedb_fts::backend::memory::MemoryBackend;
#[cfg(feature = "fts")]
pub use nodedb_fts::posting::{MatchOffset, Posting, QueryMode, TextSearchResult};
