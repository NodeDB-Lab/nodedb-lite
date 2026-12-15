// SPDX-License-Identifier: Apache-2.0

//! Incremental CSR memory accounting, dirty-collection tracking, and epoch
//! fencing for selective graph checkpoint flushes.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use nodedb_graph::GraphError;

use crate::engine::graph::csr_unit::{CsrPass, StagedPass};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::query::txn::graph::{StagedLabels, apply_labels};

/// Shared handle to [`CsrTracker`].
pub(crate) type CsrTrackerHandle = Arc<Mutex<CsrTracker>>;

/// Captured dirty CSR work for Phase 2 serialization and Phase 3 epoch-fenced commit.
pub(crate) struct CsrFlushCapture {
    pub(crate) dirty: Vec<(String, Arc<CsrIndex>, u64)>,
    pub(crate) removed: Vec<(String, u64)>,
    pub(crate) catalog: Option<(Vec<String>, u64)>,
    pub(crate) needs_complete: bool,
}

/// Tracks per-collection CSR byte footprints and checkpoint dirty state.
#[derive(Debug, Default)]
pub(crate) struct CsrTracker {
    mem_bytes: HashMap<String, usize>,
    total_mem_bytes: usize,
    dirty: HashSet<String>,
    removed: HashSet<String>,
    catalog_dirty: bool,
    epochs: HashMap<String, u64>,
    catalog_epoch: u64,
    needs_complete: bool,
}

impl CsrTracker {
    /// Seed from restored CSR indices (computes `estimated_memory_bytes()` once per collection).
    pub(crate) fn from_map(map: &HashMap<String, Arc<CsrIndex>>) -> Self {
        let mut tracker = Self::default();
        for (name, idx) in map {
            let bytes = idx.estimated_memory_bytes();
            tracker.total_mem_bytes = tracker.total_mem_bytes.saturating_add(bytes);
            tracker.mem_bytes.insert(name.clone(), bytes);
        }
        tracker
    }

    /// Cached total CSR memory bytes across all collections in O(1).
    pub(crate) fn total_mem_bytes(&self) -> usize {
        self.total_mem_bytes
    }

    /// Whether `collection` has a cached CSR memory footprint.
    pub(crate) fn has_collection(&self, collection: &str) -> bool {
        self.mem_bytes.contains_key(collection)
    }

    /// Cached CSR memory bytes for `collection`.
    pub(crate) fn collection_mem_bytes(&self, collection: &str) -> usize {
        self.mem_bytes.get(collection).copied().unwrap_or(0)
    }

    /// Whether any CSR collection or catalog state awaits flush.
    pub(crate) fn is_dirty(&self) -> bool {
        !self.dirty.is_empty()
            || !self.removed.is_empty()
            || self.catalog_dirty
            || self.needs_complete
    }

    /// Record whether open saw an incomplete CSR checkpoint that needs marking complete.
    pub(crate) fn set_needs_complete(&mut self, needs: bool) {
        self.needs_complete = needs;
    }

    fn bump_epoch(&mut self, collection: &str) -> u64 {
        let ep = self.epochs.entry(collection.to_owned()).or_insert(0);
        *ep = ep.wrapping_add(1);
        *ep
    }

    fn set_collection_bytes(&mut self, collection: &str, new_bytes: usize) -> bool {
        if let Some(prev) = self.mem_bytes.get_mut(collection) {
            self.total_mem_bytes = self
                .total_mem_bytes
                .saturating_sub(*prev)
                .saturating_add(new_bytes);
            *prev = new_bytes;
            false
        } else {
            self.total_mem_bytes = self.total_mem_bytes.saturating_add(new_bytes);
            self.mem_bytes.insert(collection.to_owned(), new_bytes);
            true
        }
    }

    /// Record an incremental byte update and dirty mark for `collection`.
    pub(crate) fn record_mutation(&mut self, collection: &str, new_bytes: usize) {
        let is_new = self.set_collection_bytes(collection, new_bytes);
        self.dirty.insert(collection.to_owned());
        self.removed.remove(collection);
        self.bump_epoch(collection);
        if is_new {
            self.catalog_dirty = true;
            self.catalog_epoch = self.catalog_epoch.wrapping_add(1);
        }
    }

    /// Mark `collection`'s CSR dirty without changing its cached byte count (e.g. label clear).
    pub(crate) fn mark_dirty_unchanged_bytes(&mut self, collection: &str) {
        self.dirty.insert(collection.to_owned());
        self.removed.remove(collection);
        self.bump_epoch(collection);
    }

    /// Recompute cached bytes once after a full replacement (`RemoteEdgeRefresh::Whole`).
    pub(crate) fn record_recomputed(&mut self, collection: &str, csr: &CsrIndex) {
        self.record_mutation(collection, csr.estimated_memory_bytes());
    }

    /// Record compacted collections (recomputing each compacted CSR's bytes once).
    pub(crate) fn record_compacted(
        &mut self,
        map: &HashMap<String, Arc<CsrIndex>>,
        compacted: &[String],
    ) {
        for name in compacted {
            if let Some(csr) = map.get(name) {
                self.record_mutation(name, csr.estimated_memory_bytes());
            }
        }
    }

    /// Replace the entire CSR map after `rebuild_graph_indices`.
    pub(crate) fn replace_all(&mut self, map: &HashMap<String, Arc<CsrIndex>>) {
        let old_cols: HashSet<String> = self.mem_bytes.keys().cloned().collect();
        self.mem_bytes.clear();
        self.total_mem_bytes = 0;

        for name in &old_cols {
            if !map.contains_key(name) {
                self.dirty.remove(name);
                self.removed.insert(name.clone());
                self.bump_epoch(name);
            }
        }
        for (name, idx) in map {
            let bytes = idx.estimated_memory_bytes();
            self.total_mem_bytes = self.total_mem_bytes.saturating_add(bytes);
            self.mem_bytes.insert(name.clone(), bytes);
            self.removed.remove(name);
            self.dirty.insert(name.clone());
            self.bump_epoch(name);
        }
        if !old_cols.is_empty() || !map.is_empty() {
            self.catalog_dirty = true;
            self.catalog_epoch = self.catalog_epoch.wrapping_add(1);
            self.needs_complete = true;
        }
    }

    /// Remove `collection` on `DropCsr`.
    pub(crate) fn record_dropped(&mut self, collection: &str) {
        let had = if let Some(prev) = self.mem_bytes.remove(collection) {
            self.total_mem_bytes = self.total_mem_bytes.saturating_sub(prev);
            true
        } else {
            false
        };
        self.dirty.remove(collection);
        self.removed.insert(collection.to_owned());
        self.bump_epoch(collection);
        if had {
            self.catalog_dirty = true;
            self.catalog_epoch = self.catalog_epoch.wrapping_add(1);
        }
    }

    /// Capture Phase 1 dirty CSR snapshots (zero heavy serialization).
    pub(crate) fn capture_flush(
        &self,
        csr_map: &HashMap<String, Arc<CsrIndex>>,
    ) -> Option<CsrFlushCapture> {
        if !self.is_dirty() {
            return None;
        }
        let mut dirty = Vec::with_capacity(self.dirty.len());
        for name in &self.dirty {
            if let Some(idx) = csr_map.get(name) {
                let epoch = self.epochs.get(name).copied().unwrap_or(0);
                dirty.push((name.clone(), Arc::clone(idx), epoch));
            }
        }
        let mut removed = Vec::with_capacity(self.removed.len());
        for name in &self.removed {
            let epoch = self.epochs.get(name).copied().unwrap_or(0);
            removed.push((name.clone(), epoch));
        }
        let catalog = self.catalog_dirty.then(|| {
            let mut names: Vec<String> = csr_map.keys().cloned().collect();
            names.sort();
            (names, self.catalog_epoch)
        });
        let needs_complete =
            self.needs_complete || !dirty.is_empty() || !removed.is_empty() || catalog.is_some();
        Some(CsrFlushCapture {
            dirty,
            removed,
            catalog,
            needs_complete,
        })
    }

    /// Epoch-fenced Phase 3 commit. Returns `true` iff all dirty CSR state is now clean.
    pub(crate) fn commit_flush(
        &mut self,
        flushed_dirty: &[(String, u64)],
        flushed_removed: &[(String, u64)],
        flushed_catalog_epoch: Option<u64>,
        mark_complete: bool,
    ) -> bool {
        for (name, ep) in flushed_dirty {
            if self.epochs.get(name).copied().unwrap_or(0) == *ep {
                self.dirty.remove(name);
            }
        }
        for (name, ep) in flushed_removed {
            if self.epochs.get(name).copied().unwrap_or(0) == *ep {
                self.removed.remove(name);
            }
        }
        if let Some(cat_ep) = flushed_catalog_epoch
            && self.catalog_epoch == cat_ep
        {
            self.catalog_dirty = false;
        }
        let all_clean = self.dirty.is_empty() && self.removed.is_empty() && !self.catalog_dirty;
        if mark_complete && all_clean {
            self.needs_complete = false;
        }
        all_clean
    }

    /// Clear `needs_complete` after durable complete-marker commit if no CSR
    /// collection or catalog became dirty since Phase 3 commit.
    pub(crate) fn clear_needs_complete_if_clean(&mut self) {
        if self.dirty.is_empty() && self.removed.is_empty() && !self.catalog_dirty {
            self.needs_complete = false;
        }
    }

    /// Current catalog epoch for checking whether catalog changed during Phase 2.
    pub(crate) fn catalog_epoch(&self) -> u64 {
        self.catalog_epoch
    }
}

/// Apply `put_edge_with_id_in_collection` and update `mem_bytes` in O(deg(src)).
pub(crate) fn tracked_put_edge(
    csr: &mut CsrIndex,
    mem_bytes: &mut usize,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
    weight: f64,
) -> Result<Option<f64>, GraphError> {
    let prev_nodes = csr.node_count();
    let prev_labels = csr.id_to_label_list().len();
    let prev_has_weights = csr.has_weighted_edges();
    let prev_has_eids = csr.has_parallel_edge_ids();
    let new_eid = !edge_id.is_empty() && csr.edge_id_index(edge_id).is_none();

    let prior = csr.edge_weight_in_collection_with_id(src, label, dst, edge_id, "");
    let ambiguous_reweight = if let Some(prev_w) = prior {
        prev_w != weight && dense_may_hold_edge(csr, src, label, dst)
    } else {
        false
    };

    let result = csr.put_edge_with_id_in_collection(src, label, dst, edge_id, "", weight);
    if result.is_err() {
        *mem_bytes = csr.estimated_memory_bytes();
        return result;
    }

    let post_has_weights = csr.has_weighted_edges();
    let post_has_eids = csr.has_parallel_edge_ids();
    if (!prev_has_weights && post_has_weights)
        || (!prev_has_eids && post_has_eids)
        || ambiguous_reweight
    {
        *mem_bytes = csr.estimated_memory_bytes();
        return result;
    }

    let mut delta = interning_delta(csr, prev_nodes, prev_labels);
    if post_has_eids && new_eid {
        delta = delta.saturating_add(edge_id.len() + 24);
    }
    if prior.is_none() {
        delta = delta.saturating_add(buffer_edge_bytes(post_has_weights, post_has_eids));
    }
    *mem_bytes = mem_bytes.saturating_add(delta);
    result
}

/// Apply `remove_edge_with_id_in_collection` and update `mem_bytes` in O(deg(src)).
pub(crate) fn tracked_remove_edge(
    csr: &mut CsrIndex,
    mem_bytes: &mut usize,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
) {
    let was_live = csr
        .edge_weight_in_collection_with_id(src, label, dst, edge_id, "")
        .is_some();
    let ambiguous_dense = was_live && dense_may_hold_edge(csr, src, label, dst);
    csr.remove_edge_with_id_in_collection(src, label, dst, edge_id, "");
    if !was_live {
        return;
    }
    if ambiguous_dense {
        *mem_bytes = csr.estimated_memory_bytes();
        return;
    }
    let edge_bytes = buffer_edge_bytes(csr.has_weighted_edges(), csr.has_parallel_edge_ids());
    *mem_bytes = mem_bytes.saturating_sub(edge_bytes);
}

/// Apply a [`StagedPass`] to `csr` while maintaining `mem_bytes` in O(batch).
pub(crate) fn tracked_apply_pass(
    csr: &mut CsrIndex,
    mem_bytes: &mut usize,
    staged: &StagedPass,
) -> Result<(), LiteError> {
    for edge in &staged.edges {
        match staged.pass {
            CsrPass::Add => {
                tracked_put_edge(
                    csr,
                    mem_bytes,
                    &edge.src,
                    &edge.label,
                    &edge.dst,
                    &edge.edge_id,
                    edge.weight,
                )
                .map(drop)
                .map_err(|e| LiteError::Storage {
                    detail: format!(
                        "graph CSR refused edge ({})-[{}]->({}): {e}",
                        edge.src, edge.label, edge.dst
                    ),
                })?;
            }
            CsrPass::Remove => {
                tracked_remove_edge(
                    csr,
                    mem_bytes,
                    &edge.src,
                    &edge.label,
                    &edge.dst,
                    &edge.edge_id,
                );
            }
        }
    }
    Ok(())
}

/// Apply [`StagedLabels`] to `csr` while maintaining `mem_bytes` in O(batch).
pub(crate) fn tracked_apply_labels(
    csr: &mut CsrIndex,
    mem_bytes: &mut usize,
    change: &StagedLabels,
) -> Result<(), LiteError> {
    let prev_nodes = csr.node_count();
    let prev_labels = csr.id_to_label_list().len();
    let res = apply_labels(csr, change);
    *mem_bytes = mem_bytes.saturating_add(interning_delta(csr, prev_nodes, prev_labels));
    res
}

fn dense_may_hold_edge(csr: &CsrIndex, src: &str, label: &str, dst: &str) -> bool {
    let Some(src_id) = csr.node_id_raw(src) else {
        return false;
    };
    let out_offsets = csr.out_offsets_slice();
    let s = src_id as usize;
    let start = out_offsets.get(s).copied().unwrap_or(0) as usize;
    let end = out_offsets.get(s + 1).copied().unwrap_or(0) as usize;
    if start >= end {
        return false;
    }
    let Some(label_id) = csr.label_id(label) else {
        return false;
    };
    let Some(dst_id) = csr.node_id_raw(dst) else {
        return false;
    };
    let targets = csr.out_targets_slice();
    let labels = csr.out_labels_slice();
    (start..end).any(|i| labels[i] == label_id && targets[i] == dst_id)
}

fn interning_delta(csr: &CsrIndex, prev_nodes: usize, prev_labels: usize) -> usize {
    let post_nodes = csr.node_count();
    let post_labels = csr.id_to_label_list().len();
    let mut delta = 0usize;
    if post_nodes > prev_nodes {
        delta = delta.saturating_add((post_nodes - prev_nodes) * 8);
        for s in &csr.id_to_node_list()[prev_nodes..post_nodes] {
            delta = delta.saturating_add(s.len() + 24);
        }
    }
    if post_labels > prev_labels {
        for s in &csr.id_to_label_list()[prev_labels..post_labels] {
            delta = delta.saturating_add(s.len() + 24);
        }
    }
    delta
}

#[inline]
fn buffer_edge_bytes(has_weights: bool, has_edge_ids: bool) -> usize {
    12 + if has_weights { 16 } else { 0 } + if has_edge_ids { 8 } else { 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csr_single_edge_memory_accounting_is_constant_time_with_graph_size() {
        let build_and_measure_single_write = |n: usize| -> (usize, std::time::Duration) {
            let mut csr = CsrIndex::new(crate::query::graph_ops::test_memory());
            let mut mem = csr.estimated_memory_bytes();
            for i in 0..n {
                let s = format!("n{i}");
                let d = format!("n{}", i + 1);
                tracked_put_edge(&mut csr, &mut mem, &s, "E", &d, "", 1.0).unwrap();
            }
            let baseline = mem;
            let start = std::time::Instant::now();
            for k in 0..200 {
                let s = format!("x{k}");
                let d = format!("y{k}");
                tracked_put_edge(&mut csr, &mut mem, &s, "E", &d, "", 1.0).unwrap();
                assert!(mem > baseline);
                tracked_remove_edge(&mut csr, &mut mem, &s, "E", &d, "");
            }
            let elapsed = start.elapsed();
            assert!(mem > baseline);
            (mem, elapsed)
        };

        let (_small_mem, small_time) = build_and_measure_single_write(50);
        let (_large_mem, large_time) = build_and_measure_single_write(5_000);
        // 100x larger graph must not cause 100x slowdown on 1-edge write/remove accounting.
        let ratio = large_time.as_nanos() as f64 / small_time.as_nanos().max(1) as f64;
        assert!(
            ratio < 20.0,
            "1-edge accounting degraded linearly with graph size: small={small_time:?}, large={large_time:?}, ratio={ratio:.1}x"
        );
    }
}
