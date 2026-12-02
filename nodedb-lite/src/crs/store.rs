// SPDX-License-Identifier: Apache-2.0

//! The stored user-defined CRS set.
//!
//! `Namespace::Meta` holds the whole set under one key, as one MessagePack
//! `CustomCrsSet`: every live definition and every tombstone a drop leaves.
//! One write replaces the whole value, so a change lands whole or not at all.

use nodedb_crs::CustomCrsSet;
use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

/// The `Namespace::Meta` key of the set.
const CUSTOM_CRS_SET_KEY: &[u8] = b"meta:spatial_ref_sys";

/// The stored set, or the empty set when none is stored.
pub(super) async fn read<S: StorageEngine + ?Sized>(
    storage: &S,
) -> Result<CustomCrsSet, LiteError> {
    let Some(bytes) = storage.get(Namespace::Meta, CUSTOM_CRS_SET_KEY).await? else {
        return Ok(CustomCrsSet::new());
    };
    decode(&bytes)
}

/// Replace the stored set with `set` in one write.
pub(super) async fn write<S: StorageEngine + ?Sized>(
    storage: &S,
    set: &CustomCrsSet,
) -> Result<(), LiteError> {
    let value = zerompk::to_msgpack_vec(set).map_err(|e| LiteError::Serialization {
        detail: format!("encode user-defined CRS set: {e}"),
    })?;
    storage
        .batch_write(&[WriteOp::Put {
            ns: Namespace::Meta,
            key: CUSTOM_CRS_SET_KEY.to_vec(),
            value,
        }])
        .await
        .map_err(|e| e.within("write user-defined CRS set"))
}

/// Decode stored set bytes. Bytes that do not decode are stored-data damage.
fn decode(bytes: &[u8]) -> Result<CustomCrsSet, LiteError> {
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Corrupted {
        detail: format!("decode user-defined CRS set under Meta key 'meta:spatial_ref_sys': {e}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use nodedb_crs::{CustomCrsState, Srid, parse_proj_string};

    #[tokio::test]
    async fn the_set_round_trips_with_its_tombstones() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        assert!(read(&storage).await.expect("read").is_empty());

        let live = Srid::new(910_010).expect("user code");
        let dropped = Srid::new(910_011).expect("user code");
        let mut set = CustomCrsSet::new();
        for srid in [live, dropped] {
            let def = parse_proj_string(srid, "tm", "+proj=tmerc +lon_0=101 +ellps=GRS80")
                .expect("parses");
            set.define(def).expect("define");
        }
        set.drop_crs(dropped).expect("drop");
        write(&storage, &set).await.expect("write");

        let stored = read(&storage).await.expect("read");
        assert_eq!(stored, set);
        assert!(matches!(stored.get(live), Some(CustomCrsState::Live(_))));
        assert_eq!(stored.get(dropped), Some(&CustomCrsState::Dropped));
    }

    #[test]
    fn undecodable_bytes_are_corruption() {
        assert!(matches!(decode(&[0xc1]), Err(LiteError::Corrupted { .. })));
    }
}
