// SPDX-License-Identifier: Apache-2.0

//! How much of a store's page space holds no live data.

/// Numerator of the free-page ratio at which an automatic compaction runs.
///
/// The ratio is `AUTO_COMPACT_FREE_NUMERATOR / AUTO_COMPACT_FREE_DENOMINATOR`
/// free pages per allocated page: one in four. Below it, ordinary commits
/// reuse the free pages. A repack then frees too little file to pay for the
/// writer lock and the reader gate it holds for the whole pass.
pub const AUTO_COMPACT_FREE_NUMERATOR: u64 = 1;

/// Denominator of the free-page ratio. See [`AUTO_COMPACT_FREE_NUMERATOR`].
pub const AUTO_COMPACT_FREE_DENOMINATOR: u64 = 4;

/// A point-in-time count of free and allocated pages in a store.
///
/// [`StorageEngine::garbage_estimate`] reports it. The automatic compaction
/// task reads it to skip a pass with too little to reclaim. An explicit
/// compaction ignores it.
///
/// [`StorageEngine::garbage_estimate`]: crate::storage::engine::StorageEngine::garbage_estimate
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageGarbage {
    /// Pages on the free list, deferred frees included.
    pub free_pages: u64,
    /// Pages below the allocation high-water mark, live and free together.
    pub allocated_pages: u64,
    /// Estimated bytes pinned or waiting on deferred free-list reclamation.
    pub retained_bytes: u64,
}

impl StorageGarbage {
    /// Whether the free pages reach the automatic-compaction ratio.
    ///
    /// A store with no free page never qualifies, whatever its size.
    pub fn warrants_auto_compaction(&self) -> bool {
        if self.free_pages == 0 {
            return false;
        }
        // free / allocated >= num / den, cross-multiplied in u128 so no
        // page count overflows.
        u128::from(self.free_pages) * u128::from(AUTO_COMPACT_FREE_DENOMINATOR)
            >= u128::from(self.allocated_pages) * u128::from(AUTO_COMPACT_FREE_NUMERATOR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn garbage(free_pages: u64, allocated_pages: u64) -> StorageGarbage {
        StorageGarbage {
            free_pages,
            allocated_pages,
            retained_bytes: 0,
        }
    }

    #[test]
    fn empty_store_never_qualifies() {
        assert!(!StorageGarbage::default().warrants_auto_compaction());
        assert!(!garbage(0, 1_000).warrants_auto_compaction());
    }

    #[test]
    fn ratio_boundary_is_inclusive() {
        assert!(garbage(25, 100).warrants_auto_compaction());
        assert!(!garbage(24, 100).warrants_auto_compaction());
        assert!(garbage(100, 100).warrants_auto_compaction());
    }

    #[test]
    fn page_counts_at_the_limit_do_not_overflow() {
        assert!(garbage(u64::MAX, u64::MAX).warrants_auto_compaction());
        assert!(!garbage(1, u64::MAX).warrants_auto_compaction());
    }
}
