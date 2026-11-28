// SPDX-License-Identifier: Apache-2.0

//! The state each publication point leaves for a snapshot capture.

/// What the published commits of one store leave for a capture.
///
/// It changes only at a commit's publication point, under the reader gate.
/// A capture reads it under the same gate, so it names the captured commit.
#[derive(Debug, Clone, Copy)]
pub struct PublishedClock {
    ordinal_hw: i64,
}

impl PublishedClock {
    /// A clock whose high-water starts at `ordinal`.
    pub(crate) fn starting_at(ordinal: i64) -> Self {
        Self {
            ordinal_hw: ordinal,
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
}
