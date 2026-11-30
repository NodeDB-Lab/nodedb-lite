//! Read paths of the Lite array engine: point reads, slices, and the
//! surrogate bitmap scan. Each read merges memtable and segment versions and
//! resolves them through the bitemporal ceiling.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nodedb_array::query::ceiling::{CeilingParams, CeilingResult, ceiling_resolve_cell};
use nodedb_array::query::region::ArrayRegion;
use nodedb_array::query::slice::{DimRange, Slice};
use nodedb_array::schema::ArraySchema;
use nodedb_array::segment::{SegmentReader, extract_cell_bytes};
use nodedb_array::tile::cell_payload::CellPayload;
use nodedb_array::tile::sparse_tile::SparseTile;
use nodedb_array::types::TileId;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::{TilePayload, tile_id_for_cell};
use nodedb_types::SystemTimeScope;

use crate::engine::array::engine::{ArrayEngineState, ArrayState};
use crate::engine::array::memtable::ArrayMemtable;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// The bitemporal point a read resolves each cell at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadAt {
    /// The newest system time a version may carry. `i64::MAX` reads the
    /// live state.
    pub system_as_of: i64,
    /// `Some(t)` keeps only a version whose valid interval holds `t`.
    pub valid_at_ms: Option<i64>,
    /// `true` when the read names a system time or a valid time.
    pub temporal: bool,
}

impl ReadAt {
    /// The point a `system_time` scope names.
    ///
    /// Lite keeps every tile version by system time, so `Current` and
    /// `AsOf` read. Lite keeps no audit-log scan and no transaction
    /// ordinals, so `AllVersions`, `Pinned` and `TxnSnapshot` are refused.
    pub fn from_scope(
        op: &str,
        system_time: &SystemTimeScope,
        valid_at_ms: Option<i64>,
    ) -> Result<Self, LiteError> {
        let (system_as_of, named_system_time) = match system_time {
            SystemTimeScope::Current => (i64::MAX, false),
            SystemTimeScope::AsOf(ms) => (*ms, true),
            SystemTimeScope::AllVersions => {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "{op}: AS OF SYSTEM TIME NULL (all versions) is not supported on \
                         an array in NodeDB-Lite; read AS OF SYSTEM TIME <ms>"
                    ),
                });
            }
            SystemTimeScope::Pinned { .. } | SystemTimeScope::TxnSnapshot { .. } => {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "{op}: a pinned or transaction-snapshot system time is not supported \
                         on an array in NodeDB-Lite; read AS OF SYSTEM TIME <ms>"
                    ),
                });
            }
        };
        Ok(Self {
            system_as_of,
            valid_at_ms,
            temporal: named_system_time || valid_at_ms.is_some(),
        })
    }
}

/// One live cell and its coordinate, resolved at a [`ReadAt`].
#[derive(Debug, Clone)]
pub struct ResolvedCell {
    pub coord: Vec<CoordValue>,
    pub payload: CellPayload,
}

/// The live cells of one read, and whether its cutoff predates the array.
#[derive(Debug, Clone, Default)]
pub struct ResolvedRead {
    /// The live cells, in ascending coordinate order.
    pub cells: Vec<ResolvedCell>,
    /// `true` when the array holds a tile version and every version is newer
    /// than the system-time cutoff. Origin reports the same flag.
    pub truncated_before_horizon: bool,
}

impl ArrayState {
    /// Read the most recent live payload for `coord` at or before `system_as_of`.
    /// Returns `None` for NotFound, Tombstoned, or Erased results.
    pub(crate) async fn read_coord<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        coord: &[CoordValue],
        system_as_of: i64,
    ) -> Result<Option<CellPayload>, LiteError> {
        let seg_ids: Vec<u64> = self.manifest.segments.iter().map(|s| s.id).collect();

        let tile_id = tile_id_for_cell(&self.schema, coord, system_as_of).map_err(|e| {
            LiteError::Storage {
                detail: format!("tile_id_for_cell: {e}"),
            }
        })?;
        let hilbert_prefix = tile_id.hilbert_prefix;

        let mem_versions = self
            .memtable
            .iter_cell_versions(hilbert_prefix, system_as_of, coord);

        let seg_versions = cell_versions_from_segments(
            storage,
            name,
            &seg_ids,
            hilbert_prefix,
            system_as_of,
            coord,
        )
        .await?;

        let mut all_versions: Vec<(TileId, Vec<u8>)> =
            mem_versions.into_iter().chain(seg_versions).collect();
        // ceiling_resolve_cell requires newest-first ordering.
        all_versions.sort_unstable_by_key(|v| std::cmp::Reverse(v.0.system_from_ms));

        let params = CeilingParams {
            system_as_of,
            valid_at_ms: None,
        };
        let result = ceiling_resolve_cell(
            all_versions.iter().map(|(id, b)| (*id, b.as_slice())),
            coord,
            &params,
        )
        .map_err(|e| LiteError::Storage {
            detail: format!("ceiling_resolve_cell: {e}"),
        })?;

        match result {
            CeilingResult::Live(payload) => Ok(Some(payload)),
            CeilingResult::Tombstoned | CeilingResult::Erased | CeilingResult::NotFound => Ok(None),
        }
    }

    /// Return all live cells whose coordinates fall within `ranges` at or
    /// before `system_as_of`.
    pub(crate) async fn slice<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        ranges: Vec<Option<DimRange>>,
        system_as_of: i64,
    ) -> Result<Vec<CellPayload>, LiteError> {
        let region = ArrayRegion::new(Slice::new(ranges), None);
        let at = ReadAt {
            system_as_of,
            valid_at_ms: None,
            temporal: false,
        };
        let read = self.resolve_cells(storage, name, &region, at).await?;
        Ok(read.cells.into_iter().map(|c| c.payload).collect())
    }

    /// Every live cell of `name` inside `region`, resolved at `at`.
    pub(crate) async fn resolve_cells<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        region: &ArrayRegion,
        at: ReadAt,
    ) -> Result<ResolvedRead, LiteError> {
        let ReadAt {
            system_as_of,
            valid_at_ms,
            ..
        } = at;

        let mut segment_bytes = Vec::with_capacity(self.manifest.segments.len());
        for seg in &self.manifest.segments {
            segment_bytes
                .push(crate::engine::array::segments::load_segment(storage, name, seg.id).await?);
        }
        let readers = segment_bytes
            .iter()
            .map(|bytes| crate::engine::array::segments::open_reader(bytes.as_slice()))
            .collect::<Result<Vec<_>, _>>()?;
        let mem_ids: Vec<TileId> = self.memtable.tiles_iter().collect();
        let truncated_before_horizon = cutoff_predates_versions(&readers, &mem_ids, system_as_of);
        let prefixes = prefixes_to_read(&readers, &mem_ids, system_as_of, region);

        // coord_key → Vec<(TileId, cell_bytes)>. The memtable goes first, so
        // at one system time its newer write sorts ahead of a segment's.
        let mut coord_versions: HashMap<Vec<u8>, Vec<(TileId, Vec<u8>)>> = HashMap::new();
        let mem_tiles = self
            .memtable
            .drain_all_tiles_read_only(system_as_of, &self.schema)?;
        for (tile_id, tile) in &mem_tiles {
            collect_tile_into_map(tile, *tile_id, &mut coord_versions)?;
        }
        for reader in &readers {
            for (idx, entry) in reader.tiles().iter().enumerate() {
                let tile_id = entry.tile_id;
                if tile_id.system_from_ms > system_as_of
                    || !prefixes.contains(&tile_id.hilbert_prefix)
                {
                    continue;
                }
                let payload = reader.read_tile(idx).map_err(|e| LiteError::Storage {
                    detail: format!("read_tile: {e}"),
                })?;
                if let TilePayload::Sparse(tile) = &payload {
                    collect_tile_into_map(tile, tile_id, &mut coord_versions)?;
                }
            }
        }

        // Ceiling + region filter. The prepared region holds a CRS
        // transformer, so it is built after the last await.
        let region = region.prepare();
        let mut results = Vec::new();
        for (coord_key, mut versions) in coord_versions {
            versions.sort_by_key(|v| std::cmp::Reverse(v.0.system_from_ms));

            let coord: Vec<CoordValue> =
                zerompk::from_msgpack(&coord_key).map_err(|e| LiteError::Serialization {
                    detail: format!("decode coord: {e}"),
                })?;
            if !region.contains(&coord) {
                continue;
            }

            let params = CeilingParams {
                system_as_of,
                valid_at_ms,
            };
            let result = ceiling_resolve_cell(
                versions.iter().map(|(id, b)| (*id, b.as_slice())),
                &coord,
                &params,
            )
            .map_err(|e| LiteError::Storage {
                detail: format!("ceiling_resolve_cell: {e}"),
            })?;

            if let CeilingResult::Live(payload) = result {
                results.push(ResolvedCell { coord, payload });
            }
        }
        results.sort_by(|a, b| {
            a.coord
                .partial_cmp(&b.coord)
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        Ok(ResolvedRead {
            cells: results,
            truncated_before_horizon,
        })
    }

    /// Return the set of surrogates for all live cells whose coordinates
    /// fall within `ranges` at or before `system_as_of`.
    pub(crate) async fn surrogate_bitmap_scan<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        ranges: Vec<Option<DimRange>>,
        system_as_of: i64,
    ) -> Result<roaring::RoaringBitmap, LiteError> {
        let cells = self.slice(storage, name, ranges, system_as_of).await?;
        let mut bitmap = roaring::RoaringBitmap::new();
        for payload in cells {
            bitmap.insert(payload.surrogate.as_u32());
        }
        Ok(bitmap)
    }
}

impl ArrayEngineState {
    fn array_state(&self, name: &str) -> Result<&ArrayState, LiteError> {
        self.arrays
            .get(name)
            .map(Arc::as_ref)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            })
    }

    /// Read the most recent live payload for `coord` at or before `system_as_of`.
    /// Returns `None` for NotFound, Tombstoned, or Erased results.
    pub async fn read_coord<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        coord: &[CoordValue],
        system_as_of: i64,
    ) -> Result<Option<CellPayload>, LiteError> {
        self.array_state(name)?
            .read_coord(storage, name, coord, system_as_of)
            .await
    }

    /// Return all live cells whose coordinates fall within `ranges` at or
    /// before `system_as_of`.
    pub async fn slice<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        ranges: Vec<Option<DimRange>>,
        system_as_of: i64,
    ) -> Result<Vec<CellPayload>, LiteError> {
        self.array_state(name)?
            .slice(storage, name, ranges, system_as_of)
            .await
    }

    /// Every live cell of `name` inside `region`, resolved at `at`.
    pub async fn resolve_cells<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        region: &ArrayRegion,
        at: ReadAt,
    ) -> Result<ResolvedRead, LiteError> {
        self.array_state(name)?
            .resolve_cells(storage, name, region, at)
            .await
    }

    /// Return the set of surrogates for all live cells whose coordinates
    /// fall within `ranges` at or before `system_as_of`.
    pub async fn surrogate_bitmap_scan<S: StorageEngine>(
        &self,
        storage: &Arc<S>,
        name: &str,
        ranges: Vec<Option<DimRange>>,
        system_as_of: i64,
    ) -> Result<roaring::RoaringBitmap, LiteError> {
        self.array_state(name)?
            .surrogate_bitmap_scan(storage, name, ranges, system_as_of)
            .await
    }
}

/// The tile prefixes a read of `region` at `system_as_of` must resolve.
///
/// A segment prefix joins when one of its versions at the cutoff has an MBR
/// the region can meet. Each memtable prefix at the cutoff joins.
fn prefixes_to_read(
    readers: &[SegmentReader<'_>],
    mem_ids: &[TileId],
    system_as_of: i64,
    region: &ArrayRegion,
) -> HashSet<u64> {
    let mut prefixes: HashSet<u64> = mem_ids
        .iter()
        .filter(|id| id.system_from_ms <= system_as_of)
        .map(|id| id.hilbert_prefix)
        .collect();
    for reader in readers {
        for entry in reader.tiles() {
            if entry.tile_id.system_from_ms <= system_as_of && region.tile_may_contain(&entry.mbr) {
                prefixes.insert(entry.tile_id.hilbert_prefix);
            }
        }
    }
    prefixes
}

/// `true` when the array holds a tile version and none is at or before
/// `system_as_of`.
fn cutoff_predates_versions(
    readers: &[SegmentReader<'_>],
    mem_ids: &[TileId],
    system_as_of: i64,
) -> bool {
    let mut stamps = readers
        .iter()
        .flat_map(|reader| reader.tiles().iter().map(|e| e.tile_id.system_from_ms))
        .chain(mem_ids.iter().map(|id| id.system_from_ms))
        .peekable();
    stamps.peek().is_some() && stamps.all(|stamp| stamp > system_as_of)
}

async fn cell_versions_from_segments<S: StorageEngine>(
    storage: &Arc<S>,
    name: &str,
    seg_ids: &[u64],
    hilbert_prefix: u64,
    system_as_of: i64,
    coord: &[CoordValue],
) -> Result<Vec<(TileId, Vec<u8>)>, LiteError> {
    let tile_payloads = crate::engine::array::segments::collect_tile_versions_across_segments(
        storage,
        name,
        seg_ids,
        hilbert_prefix,
        system_as_of,
    )
    .await?;
    let mut out = Vec::new();
    for (tile_id, payload) in tile_payloads {
        if let TilePayload::Sparse(tile) = &payload
            && let Ok(Some(cell_bytes)) = extract_cell_bytes(tile, coord)
        {
            out.push((tile_id, cell_bytes));
        }
    }
    Ok(out)
}

fn collect_tile_into_map(
    tile: &SparseTile,
    tile_id: TileId,
    acc: &mut HashMap<Vec<u8>, Vec<(TileId, Vec<u8>)>>,
) -> Result<(), LiteError> {
    let n = tile.row_count();
    for row in 0..n {
        let coord = tile_row_coord(tile, row)?;
        let key = zerompk::to_msgpack_vec(&coord).map_err(|e| LiteError::Serialization {
            detail: format!("encode coord: {e}"),
        })?;
        if let Ok(Some(cell_bytes)) = extract_cell_bytes(tile, &coord) {
            acc.entry(key).or_default().push((tile_id, cell_bytes));
        }
    }
    Ok(())
}

fn tile_row_coord(tile: &SparseTile, row: usize) -> Result<Vec<CoordValue>, LiteError> {
    let arity = tile.dim_dicts.len();
    let mut coord = Vec::with_capacity(arity);
    for dim_idx in 0..arity {
        let dict = tile
            .dim_dicts
            .get(dim_idx)
            .ok_or_else(|| LiteError::Storage {
                detail: format!("tile_row_coord: dim {dim_idx} missing"),
            })?;
        let entry_idx = *dict.indices.get(row).ok_or_else(|| LiteError::Storage {
            detail: format!("tile_row_coord: row {row} out of range"),
        })? as usize;
        let val = dict
            .values
            .get(entry_idx)
            .ok_or_else(|| LiteError::Storage {
                detail: format!("tile_row_coord: dict entry {entry_idx} missing"),
            })?;
        coord.push(val.clone());
    }
    Ok(coord)
}

impl ArrayMemtable {
    /// Read-only snapshot of all tile-version entries at or before
    /// `system_as_of`, materialised as `SparseTile`s.
    pub fn drain_all_tiles_read_only(
        &self,
        system_as_of: i64,
        schema: &ArraySchema,
    ) -> Result<Vec<(TileId, SparseTile)>, LiteError> {
        // Collect all prefixes in the memtable.
        let mut prefixes: std::collections::HashSet<u64> = std::collections::HashSet::new();
        for id in self.tiles_iter() {
            if id.system_from_ms <= system_as_of {
                prefixes.insert(id.hilbert_prefix);
            }
        }
        let mut result = Vec::new();
        for prefix in prefixes {
            let mut tiles = self.iter_tiles_for_prefix(prefix, system_as_of, schema)?;
            result.append(&mut tiles);
        }
        Ok(result)
    }
}
