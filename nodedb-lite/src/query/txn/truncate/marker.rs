// SPDX-License-Identifier: Apache-2.0

//! The marker a `TRUNCATE` inside a block leaves for the block's COMMIT.
//!
//! The statement clears the collection's candidate at once, so every later
//! read of the block sees an empty collection plus its later writes. The
//! marker holds the effects that only COMMIT applies:
//! - the derived overlays the clear empties, before the block's own derived
//!   changes publish;
//! - the metric samples of a timeseries collection;
//! - the `RESTART IDENTITY` sequence reset, after the batch is durable.
//!
//! A ROLLBACK drops the marker with the candidate. A ROLLBACK TO a savepoint
//! taken before the truncate restores both.

/// The derived overlays a truncate empties at COMMIT.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Overlays {
    /// The candidate's own derived changes cover every overlay.
    #[default]
    None,
    /// The R-tree entries of the collection.
    Spatial,
    /// The R-tree entries and every text posting of the collection.
    SpatialAndText,
}

/// What one or more truncates of one collection leave for COMMIT.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TruncateMarker {
    pub(crate) overlays: Overlays,
    /// COMMIT clears the samples the metric engine holds for the collection.
    pub(crate) metric: bool,
    /// COMMIT restarts every sequence of the collection once the batch is durable.
    pub(crate) restart_identity: bool,
}

impl TruncateMarker {
    /// Fold a later truncate of the same collection into this marker.
    pub(crate) fn merge(&mut self, later: TruncateMarker) {
        self.overlays = self.overlays.max(later.overlays);
        self.metric |= later.metric;
        self.restart_identity |= later.restart_identity;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_truncate_widens_the_marker() {
        let mut marker = TruncateMarker {
            overlays: Overlays::Spatial,
            metric: false,
            restart_identity: true,
        };
        marker.merge(TruncateMarker {
            overlays: Overlays::SpatialAndText,
            metric: true,
            restart_identity: false,
        });
        assert_eq!(marker.overlays, Overlays::SpatialAndText);
        assert!(marker.metric);
        assert!(marker.restart_identity);
    }
}
