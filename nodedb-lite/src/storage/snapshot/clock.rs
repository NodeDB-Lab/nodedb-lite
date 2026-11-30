// SPDX-License-Identifier: Apache-2.0

//! The state each publication point leaves for a snapshot capture.

/// What the published commits of one store leave for a capture.
///
/// It changes only at a commit's publication point, under the reader gate.
/// A capture reads it under the same gate, so it names the captured commit.
#[derive(Debug, Clone, Copy)]
pub struct PublishedClock {
    ordinal_hw: i64,
    source_seq: u64,
}

impl PublishedClock {
    /// A clock whose high-water starts at `ordinal`.
    pub(crate) fn starting_at(ordinal: i64) -> Self {
        Self {
            ordinal_hw: ordinal,
            source_seq: 0,
        }
    }

    /// Raise the high-water to `ordinal`. A lower ordinal changes nothing.
    pub(crate) fn advance(&mut self, ordinal: i64) {
        self.ordinal_hw = self.ordinal_hw.max(ordinal);
    }

    /// The highest system-time ordinal any published commit stamped.
    pub(crate) fn ordinal_hw(&self) -> i64 {
        self.ordinal_hw
    }

    /// Advance the published source-write sequence number on commit publication.
    pub(crate) fn advance_source_seq(&mut self) {
        self.source_seq = self.source_seq.wrapping_add(1);
    }

    /// The published source-write sequence number.
    pub(crate) fn source_seq(&self) -> u64 {
        self.source_seq
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advance_never_lowers_the_high_water() {
        let mut clock = PublishedClock::starting_at(10);
        clock.advance(5);
        assert_eq!(clock.ordinal_hw(), 10);
        clock.advance(20);
        assert_eq!(clock.ordinal_hw(), 20);
    }

    #[test]
    fn advance_source_seq_increments_monotonically() {
        let mut clock = PublishedClock::starting_at(10);
        assert_eq!(clock.source_seq(), 0);
        clock.advance_source_seq();
        assert_eq!(clock.source_seq(), 1);
        clock.advance_source_seq();
        assert_eq!(clock.source_seq(), 2);
        assert_eq!(clock.ordinal_hw(), 10);
    }
}
