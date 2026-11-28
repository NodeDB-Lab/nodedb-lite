pub mod analyzer;
pub(crate) mod catalog;
pub mod checkpoint;
// A sync purge drops a collection's text, and wasm32 builds have no sync client.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod collection_drop;
pub(crate) mod coordinator;
pub(crate) mod critical;
pub mod key;
pub(crate) mod maintain;
pub mod manager;
pub(crate) mod ordinal_admission;
pub(crate) mod rebuild;
pub mod search;
pub mod state;
pub(crate) mod writer_owner;

pub use key::FtsIndexKey;
pub use manager::FtsCollectionManager;
pub(crate) use search::{
    TextSearchRequest, run_text_search, run_text_search_at, run_text_search_staged,
};
pub use state::{FtsState, LiteFtsIndex};

// Re-export types callers need.
pub use nodedb_fts::FtsIndex;
pub use nodedb_fts::backend::FtsBackend;
pub use nodedb_fts::backend::memory::MemoryBackend;
pub use nodedb_fts::posting::{MatchOffset, Posting, QueryMode, TextSearchResult};
