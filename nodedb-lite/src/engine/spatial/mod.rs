pub mod checkpoint;
mod checkpoint_payload;
pub(crate) mod identity;
pub mod index;
pub(crate) mod row_patch;
pub mod versions;

pub use index::SpatialIndexManager;
