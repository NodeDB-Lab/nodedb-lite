// SPDX-License-Identifier: Apache-2.0

//! Payload shapes shared by canonical checkpoint reads and writes.

use nodedb_fts::block::CompactPosting;
use nodedb_types::Surrogate;
use serde::{Deserialize, Serialize};

pub(crate) use super::keys::{
    COLLECTIONS_KEY, LAYOUT_KEY, SURROGATES_KEY, doclens_key, meta_key, posting_key,
    posting_prefix, segment_name,
};

/// Existing per-field layout value. Identity encoding does not change its version.
pub(crate) const LAYOUT_PER_FIELD: u8 = 2;
pub(super) const META_SUBKEYS: &[&str] = &["fieldnorms", "analyzer", "language", "fuzzy"];
pub(super) const DB: u64 = 0;
pub(super) const TID: u64 = 0;

#[derive(Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(super) struct FtsSurrogateState {
    pub id_to_surrogate: Vec<(String, u32)>,
    pub next_surrogate: u32,
}

pub(super) type SerPosting = (u32, u32, u8, Vec<u32>);
/// Terms are bare. The enclosing canonical index identity owns their scope.
pub(super) type PostingsBlob = Vec<(String, Vec<SerPosting>)>;

pub(super) fn compact_to_ser(p: &CompactPosting) -> SerPosting {
    (p.doc_id.0, p.term_freq, p.fieldnorm, p.positions.clone())
}

pub(super) fn ser_to_compact(s: SerPosting) -> CompactPosting {
    CompactPosting {
        doc_id: Surrogate(s.0),
        term_freq: s.1,
        fieldnorm: s.2,
        positions: s.3,
    }
}
