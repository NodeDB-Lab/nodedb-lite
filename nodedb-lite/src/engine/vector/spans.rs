// SPDX-License-Identifier: Apache-2.0

//! System-time spans of the nodes of Lite's HNSW indexes.
//!
//! Every insert stamps its node with the write's system-time ordinal. An
//! update or a delete ends the document's node at the write's ordinal. The
//! node stays in its index soft-deleted, so a current search skips it, and a
//! search at an earlier cut admits it again. A node is visible at ordinal
//! `S` iff `sys_from <= S < sys_to`. A live node has no `sys_to`.
//!
//! A live node without a span is visible at every retained cut. An ended
//! node keeps its span, and the document id it held, until a purge drops
//! every version ended at or below the purge horizon.
//!
//! The admission rule of a search at a cut is the shared
//! [`nodedb_vector::NodeFilter`]. The spans live here, keyed by document id,
//! because Lite binds nodes to string document ids and builds for wasm32,
//! where the shared crate's surrogate-keyed version store is absent.

use std::collections::HashMap;

use roaring::RoaringBitmap;

/// The system-time span of one node.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NodeSpan {
    /// The document the node holds the vector of.
    doc_id: String,
    /// The ordinal of the write that inserted the node. `i64::MIN` for a
    /// node whose insert no retained cut reads below.
    sys_from: i64,
    /// The ordinal of the write that ended the node. `None` while live.
    sys_to: Option<i64>,
}

impl NodeSpan {
    fn visible_at(&self, at: i64) -> bool {
        self.sys_from <= at && self.sys_to.is_none_or(|to| at < to)
    }
}

/// The admission sets of a search at one cut, by node id.
#[derive(Debug, Default)]
pub struct CutSets {
    /// Live nodes inserted after the cut.
    pub hide: RoaringBitmap,
    /// Ended nodes visible at the cut.
    pub revive: RoaringBitmap,
}

/// The spans of one index's nodes.
#[derive(Debug, Default, Clone)]
pub struct IndexSpans {
    spans: HashMap<u32, NodeSpan>,
}

/// One persisted span: `(node, doc_id, sys_from, sys_to)`.
pub type PersistedSpan = (u32, String, i64, Option<i64>);

/// The persisted spans of every index: `(index_key, spans)`.
pub type PersistedSpans = Vec<(crate::engine::vector::VectorIndexKey, Vec<PersistedSpan>)>;

impl IndexSpans {
    /// Record `node` as inserted for `doc_id` at `sys_from`.
    pub fn record_live(&mut self, node: u32, doc_id: &str, sys_from: i64) {
        self.spans.insert(
            node,
            NodeSpan {
                doc_id: doc_id.to_owned(),
                sys_from,
                sys_to: None,
            },
        );
    }

    /// End `node` of `doc_id` at `sys_to`. A node with no span ends with
    /// `sys_from = i64::MIN`. An already ended node keeps its first end.
    pub fn end(&mut self, node: u32, doc_id: &str, sys_to: i64) {
        let span = self.spans.entry(node).or_insert_with(|| NodeSpan {
            doc_id: doc_id.to_owned(),
            sys_from: i64::MIN,
            sys_to: None,
        });
        if span.sys_to.is_none() {
            span.sys_to = Some(sys_to);
        }
    }

    /// The document an ended node held, so a search hit on it resolves.
    pub fn ended_doc(&self, node: u32) -> Option<&str> {
        self.spans
            .get(&node)
            .filter(|span| span.sys_to.is_some())
            .map(|span| span.doc_id.as_str())
    }

    /// The admission sets of a search at `at`. Cost is the number of spans
    /// no purge dropped yet.
    pub fn cut_sets(&self, at: i64) -> CutSets {
        let mut sets = CutSets::default();
        for (&node, span) in &self.spans {
            match span.sys_to {
                None if span.sys_from > at => {
                    sets.hide.insert(node);
                }
                Some(_) if span.visible_at(at) => {
                    sets.revive.insert(node);
                }
                None | Some(_) => {}
            }
        }
        sets
    }

    /// Drop every span a cut at or above `horizon` cannot need: ended nodes
    /// with `sys_to <= horizon`, and live nodes with `sys_from <= horizon`.
    /// The version visible at the horizon stays. Returns the number of ended
    /// node versions dropped. Their nodes stay soft-deleted.
    pub fn purge_below(&mut self, horizon: i64) -> usize {
        let mut dropped = 0;
        self.spans.retain(|_, span| match span.sys_to {
            Some(to) if to <= horizon => {
                dropped += 1;
                false
            }
            Some(_) => true,
            None => span.sys_from > horizon,
        });
        dropped
    }

    /// Drop every span of `doc_id`, so no cut reads its nodes.
    ///
    /// Returns the spans dropped.
    pub fn forget_doc(&mut self, doc_id: &str) -> usize {
        let before = self.spans.len();
        self.spans.retain(|_, span| span.doc_id != doc_id);
        before - self.spans.len()
    }

    pub(crate) fn memory_usage_bytes(&self) -> usize {
        self.spans.capacity() * (std::mem::size_of::<(u32, NodeSpan)>() + 1)
            + self
                .spans
                .values()
                .map(|span| span.doc_id.capacity())
                .sum::<usize>()
    }

    /// Number of spans held.
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    /// Whether no span is held.
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    pub(crate) fn to_entries(&self) -> Vec<PersistedSpan> {
        let mut entries: Vec<PersistedSpan> = self
            .spans
            .iter()
            .map(|(&node, s)| (node, s.doc_id.clone(), s.sys_from, s.sys_to))
            .collect();
        entries.sort_unstable_by_key(|e| e.0);
        entries
    }

    /// The spans renumbered by a compaction map: `map[old]` is the new
    /// node, or `u32::MAX` for a removed node. A span of a removed node or
    /// of a node past the map drops.
    pub(crate) fn remapped(&self, map: &[u32]) -> Self {
        let spans = self
            .spans
            .iter()
            .filter_map(|(&node, span)| {
                let new = *map.get(node as usize)?;
                (new != u32::MAX).then(|| (new, span.clone()))
            })
            .collect();
        Self { spans }
    }

    pub(crate) fn from_entries(entries: Vec<PersistedSpan>) -> Self {
        let spans = entries
            .into_iter()
            .map(|(node, doc_id, sys_from, sys_to)| {
                (
                    node,
                    NodeSpan {
                        doc_id,
                        sys_from,
                        sys_to,
                    },
                )
            })
            .collect();
        Self { spans }
    }
}

/// The spans of every HNSW index, keyed by index key.
#[derive(Debug, Default, Clone)]
pub struct VectorSpans {
    indexes: HashMap<crate::engine::vector::VectorIndexKey, IndexSpans>,
}

impl VectorSpans {
    pub(crate) fn replace_index(
        &mut self,
        key: &crate::engine::vector::VectorIndexKey,
        spans: IndexSpans,
    ) {
        if spans.is_empty() {
            self.indexes.remove(key);
        } else {
            self.indexes.insert(key.clone(), spans);
        }
    }
    /// The spans of `index_key`, when it holds any.
    pub fn index(&self, index_key: &crate::engine::vector::VectorIndexKey) -> Option<&IndexSpans> {
        self.indexes.get(index_key)
    }

    /// The spans of `index_key`, created empty on first use.
    pub fn index_entry(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
    ) -> &mut IndexSpans {
        self.indexes.entry(index_key.to_owned()).or_default()
    }

    /// Drop every span of `index_key`. A dropped, truncated, or rebuilt
    /// index renumbers or loses its nodes, so its spans name no node.
    pub fn forget_index(&mut self, index_key: &crate::engine::vector::VectorIndexKey) {
        self.indexes.remove(index_key);
    }

    /// Every index key holding spans.
    pub fn index_keys(&self) -> Vec<crate::engine::vector::VectorIndexKey> {
        self.indexes.keys().cloned().collect()
    }

    /// Purge `index_key` below `horizon`, as [`IndexSpans::purge_below`]
    /// does. An index left without spans leaves the map.
    pub fn purge_below(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
        horizon: i64,
    ) -> usize {
        let Some(spans) = self.indexes.get_mut(index_key) else {
            return 0;
        };
        let dropped = spans.purge_below(horizon);
        if spans.is_empty() {
            self.indexes.remove(index_key);
        }
        dropped
    }

    /// Every span, ordered by index key then node, for a checkpoint.
    /// [`IndexSpans::forget_doc`] in index `index_key`. Returns the spans dropped.
    pub fn forget_doc(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
        doc_id: &str,
    ) -> usize {
        let Some(spans) = self.indexes.get_mut(index_key) else {
            return 0;
        };
        let dropped = spans.forget_doc(doc_id);
        if spans.is_empty() {
            self.indexes.remove(index_key);
        }
        dropped
    }

    pub fn to_entries(&self) -> PersistedSpans {
        let mut entries: PersistedSpans = self
            .indexes
            .iter()
            .map(|(key, spans)| (key.clone(), spans.to_entries()))
            .collect();
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        entries
    }

    /// The spans a checkpoint recorded.
    pub fn from_entries(entries: PersistedSpans) -> Self {
        let indexes = entries
            .into_iter()
            .map(|(key, spans)| (key, IndexSpans::from_entries(spans)))
            .collect();
        Self { indexes }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::vector::VectorIndexKey;

    #[test]
    fn a_span_is_visible_from_its_insert_until_its_end() {
        let mut v = IndexSpans::default();
        v.record_live(1, "a", 10);
        v.end(1, "a", 20);
        v.record_live(2, "a", 20);
        v.record_live(3, "b", 30);
        let at15 = v.cut_sets(15);
        assert!(at15.revive.contains(1));
        assert!(at15.hide.contains(2) && at15.hide.contains(3));
        let at25 = v.cut_sets(25);
        assert!(at25.revive.is_empty(), "the update at 20 replaces node 1");
        assert!(!at25.hide.contains(2));
        assert!(at25.hide.contains(3));
        assert_eq!(v.ended_doc(1), Some("a"));
        assert_eq!(v.ended_doc(2), None, "a live node is no ended node");
    }

    #[test]
    fn forgetting_a_doc_drops_only_its_spans() {
        let key = VectorIndexKey::new("docs", "");
        let mut spans = VectorSpans::default();
        let index = spans.index_entry(&key);
        index.record_live(1, "a", 10);
        index.end(1, "a", 20);
        index.record_live(2, "a", 20);
        index.end(2, "a", 30);
        index.record_live(4, "a", 30);
        index.record_live(3, "b", 10);
        index.end(3, "b", 20);
        assert_eq!(spans.forget_doc(&key, "a"), 3);
        let index = spans.index(&key).expect("b keeps its span");
        assert_eq!(index.ended_doc(1), None);
        assert_eq!(index.ended_doc(2), None);
        assert_eq!(index.ended_doc(3), Some("b"));
        assert_eq!(spans.forget_doc(&key, "b"), 1);
        assert!(spans.index(&key).is_none(), "an empty index is dropped");
    }

    #[test]
    fn an_end_keeps_its_first_ordinal() {
        let mut v = IndexSpans::default();
        v.end(4, "a", 20);
        v.end(4, "a", 30);
        assert!(v.cut_sets(25).revive.is_empty());
        assert!(v.cut_sets(i64::MIN).revive.contains(4));
    }

    #[test]
    fn purge_keeps_the_version_visible_at_the_horizon() {
        let mut v = IndexSpans::default();
        v.record_live(1, "a", 10);
        v.end(1, "a", 20);
        v.record_live(2, "a", 20);
        v.end(2, "a", 30);
        v.record_live(3, "a", 30);
        assert_eq!(v.purge_below(25), 1);
        assert!(v.cut_sets(25).revive.contains(2));
        assert_eq!(v.purge_below(35), 1);
        assert!(v.is_empty(), "every retained cut reads node 3");
    }

    #[test]
    fn remapped_spans_follow_the_map_and_drop_removed_nodes() {
        let mut v = IndexSpans::default();
        v.record_live(0, "a", 10);
        v.end(0, "a", 20);
        v.record_live(1, "b", 15);
        v.end(2, "c", 30);
        let out = v.remapped(&[u32::MAX, 0, 1]);
        assert_eq!(out.len(), 2);
        assert_eq!(out.ended_doc(0), None, "old node 1 is live");
        assert_eq!(out.ended_doc(1), Some("c"));
        assert!(out.cut_sets(12).hide.contains(0));
    }

    #[test]
    fn entries_round_trip() {
        let mut all = VectorSpans::default();
        all.index_entry(&VectorIndexKey::new("c", ""))
            .record_live(1, "a", 10);
        all.index_entry(&VectorIndexKey::new("c", ""))
            .end(1, "a", 20);
        all.index_entry(&VectorIndexKey::new("c", "f"))
            .record_live(0, "b", 5);
        let back = VectorSpans::from_entries(all.to_entries());
        assert_eq!(back.to_entries(), all.to_entries());
        assert_eq!(
            back.index(&VectorIndexKey::new("c", ""))
                .and_then(|s| s.ended_doc(1)),
            Some("a")
        );
        let mut purged = back;
        assert_eq!(purged.purge_below(&VectorIndexKey::new("c", ""), 25), 1);
        assert!(
            purged.index(&VectorIndexKey::new("c", "")).is_none(),
            "an empty index leaves the map"
        );
    }
}
