// SPDX-License-Identifier: Apache-2.0

//! Reads at a past system-time cut and the version purge of Lite's R-trees.
//!
//! Each tree keeps its ended entries in the shared R-tree history. A write
//! stamps its entry with the write's ordinal, and an update or a delete ends
//! the replaced entry at the write's ordinal. The checkpoint carries the
//! history.

use std::collections::HashMap;

use nodedb_spatial::rtree::{CutCandidate, NnResult, RTreeEntry};
use nodedb_types::{BboxSpace, BoundingBox};

use super::index::SpatialIndexManager;

impl SpatialIndexManager {
    /// Whether `collection.field` has an R-tree.
    pub fn has_tree(&self, collection: &str, field: &str) -> bool {
        self.indices
            .contains_key(&(collection.to_string(), field.to_string()))
    }

    /// The ids of the documents whose entry visible at ordinal `at` has a
    /// bbox meeting `query`. A field with no tree yields none.
    pub fn search_at(
        &self,
        collection: &str,
        field: &str,
        query: &BoundingBox,
        at: i64,
    ) -> Vec<String> {
        let key = (collection.to_string(), field.to_string());
        let Some(tree) = self.indices.get(&key) else {
            return Vec::new();
        };
        tree.search_at(query, at)
            .into_iter()
            .filter_map(|candidate| match candidate {
                CutCandidate::Live(id) => {
                    self.entry_to_doc.get(&id).map(|(_, doc_id)| doc_id.clone())
                }
                CutCandidate::Ended(ended) => Some(ended.document_id.clone()),
            })
            .collect()
    }

    /// Entries of `collection.field` visible at ordinal `at` whose bbox meets `query`.
    pub fn search_entries_at(
        &self,
        collection: &str,
        field: &str,
        query: &BoundingBox,
        at: i64,
    ) -> Vec<RTreeEntry> {
        let key = (collection.to_string(), field.to_string());
        let Some(tree) = self.indices.get(&key) else {
            return Vec::new();
        };
        let live: HashMap<u64, RTreeEntry> = tree
            .search(query)
            .into_iter()
            .map(|entry| (entry.id, entry.clone()))
            .collect();
        tree.search_at(query, at)
            .into_iter()
            .filter_map(|candidate| match candidate {
                CutCandidate::Live(id) => live.get(&id).cloned(),
                CutCandidate::Ended(ended) => Some(RTreeEntry {
                    id: ended.entry_id,
                    bbox: ended.bbox,
                }),
            })
            .collect()
    }

    /// The `k` nearest entries of `collection.field` visible at ordinal `at`.
    pub fn nearest_at(
        &self,
        collection: &str,
        field: &str,
        lng: f64,
        lat: f64,
        k: usize,
        at: i64,
    ) -> Vec<NnResult> {
        if k == 0 {
            return Vec::new();
        }
        let key = (collection.to_string(), field.to_string());
        let Some(tree) = self.indices.get(&key) else {
            return Vec::new();
        };
        let space = tree.space();
        let everywhere = BoundingBox::new(
            f64::NEG_INFINITY,
            f64::NEG_INFINITY,
            f64::INFINITY,
            f64::INFINITY,
        );
        let mut results: Vec<NnResult> = self
            .search_entries_at(collection, field, &everywhere, at)
            .into_iter()
            .map(|entry| NnResult {
                entry_id: entry.id,
                bbox: entry.bbox,
                distance: min_dist_point_bbox(lng, lat, &entry.bbox, space),
            })
            .collect();
        results.sort_by(|a, b| {
            a.distance
                .partial_cmp(&b.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.truncate(k);
        results
    }

    /// Every `(collection, field)` that has an R-tree.
    pub fn tree_keys(&self) -> Vec<(String, String)> {
        self.indices.keys().cloned().collect()
    }

    /// Drop every ended entry of `collection.field` no cut at or above
    /// `horizon` reads. Returns the number of entries dropped.
    pub fn purge_versions_below(&mut self, collection: &str, field: &str, horizon: i64) -> usize {
        let key = (collection.to_string(), field.to_string());
        let purged = self
            .indices
            .get_mut(&key)
            .map_or(0, |tree| tree.purge_versions_below(horizon));
        if purged > 0 {
            self.mark_tree_dirty(key, false, false);
        }
        purged
    }

    /// The number of ended entries `collection.field` holds.
    pub fn ended_len(&self, collection: &str, field: &str) -> usize {
        self.indices
            .get(&(collection.to_string(), field.to_string()))
            .map_or(0, |tree| tree.ended_len())
    }
}

fn min_dist_point_bbox(lng: f64, lat: f64, bbox: &BoundingBox, space: BboxSpace) -> f64 {
    let dlat = if lat < bbox.min_lat {
        bbox.min_lat - lat
    } else if lat > bbox.max_lat {
        lat - bbox.max_lat
    } else {
        0.0
    };
    let wraps = match space {
        BboxSpace::Geographic => bbox.crosses_antimeridian(),
        BboxSpace::Planar => false,
    };
    let dlng = if wraps {
        if lng >= bbox.min_lng || lng <= bbox.max_lng {
            0.0
        } else {
            (bbox.min_lng - lng).min(lng - bbox.max_lng).max(0.0)
        }
    } else if lng < bbox.min_lng {
        bbox.min_lng - lng
    } else if lng > bbox.max_lng {
        lng - bbox.max_lng
    } else {
        0.0
    };
    (dlat * dlat + dlng * dlng).sqrt()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_crs::CrsContext;
    use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
    use nodedb_types::geometry::{Geometry, SridGeometry};

    use super::*;

    fn manager() -> SpatialIndexManager {
        let per_engine = usize::MAX / EngineId::ALL.len();
        let governor = Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: per_engine * EngineId::ALL.len(),
                engine_limits: EngineLimits::uniform(per_engine),
            })
            .expect("test governor"),
        );
        SpatialIndexManager::new(ScopedMemory::new(
            governor,
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            EngineId::Spatial,
        ))
    }

    /// A fresh system-time ordinal for one test write.
    fn tick() -> i64 {
        crate::runtime::next_system_ordinal(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
        )
    }

    fn point(x: f64, y: f64) -> SridGeometry {
        SridGeometry::wgs84(Geometry::point(x, y))
    }

    #[test]
    fn a_cut_reads_the_entry_visible_there_and_the_purge_drops_it() {
        let crs = CrsContext::builtin_only();
        let mut mgr = manager();
        mgr.index_document("c", "loc", "a", &point(1.0, 1.0), &crs, tick())
            .expect("index");
        let cut = tick();
        mgr.index_document("c", "loc", "b", &point(1.1, 1.1), &crs, tick())
            .expect("index");
        mgr.remove_document("c", "loc", "a", tick());
        let everywhere = BoundingBox::new(-10.0, -10.0, 10.0, 10.0);

        assert_eq!(mgr.search_at("c", "loc", &everywhere, cut), vec!["a"]);
        let now = tick();
        assert_eq!(mgr.search_at("c", "loc", &everywhere, now), vec!["b"]);
        assert_eq!(mgr.ended_len("c", "loc"), 1);
        assert_eq!(mgr.purge_versions_below("c", "loc", now), 1);
        assert_eq!(mgr.ended_len("c", "loc"), 0);
        assert_eq!(mgr.search_at("c", "loc", &everywhere, now), vec!["b"]);
        // The purge drops the starts at or below the horizon too, so the
        // live entry holds at every cut below it.
        assert_eq!(mgr.search_at("c", "loc", &everywhere, cut), vec!["b"]);
    }

    #[test]
    fn a_purge_erases_the_live_and_ended_entries_of_one_document() {
        let crs = CrsContext::builtin_only();
        let mut mgr = manager();
        let before = tick();
        mgr.index_document("c", "loc", "a", &point(1.0, 1.0), &crs, tick())
            .expect("index");
        let first = tick();
        mgr.index_document("c", "loc", "a", &point(2.0, 2.0), &crs, tick())
            .expect("move");
        mgr.index_document("c", "loc", "b", &point(3.0, 3.0), &crs, tick())
            .expect("neighbor");
        let everywhere = BoundingBox::new(-10.0, -10.0, 10.0, 10.0);
        assert_eq!(mgr.search_at("c", "loc", &everywhere, first), vec!["a"]);

        assert_eq!(mgr.purge_document("c", "a"), 2);
        let now = tick();
        for at in [before, first, now] {
            assert!(
                !mgr.search_at("c", "loc", &everywhere, at)
                    .contains(&"a".to_string()),
                "a cut at {at} reads the purged document"
            );
        }
        assert_eq!(mgr.search_at("c", "loc", &everywhere, now), vec!["b"]);
        assert_eq!(mgr.ended_len("c", "loc"), 0);
    }
}
