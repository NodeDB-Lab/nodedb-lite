// SPDX-License-Identifier: Apache-2.0

//! Retention and concurrency limits for open snapshot pins.

/// Bounds enforced on active snapshot pins of one store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct SnapshotLimits {
    /// Maximum concurrent active (non-expiring) open snapshots.
    pub max_open: usize,
    /// Maximum lifetime of an open snapshot in milliseconds before expiry.
    pub max_age_ms: u64,
    /// Maximum retained bytes before oldest pins mark expiring.
    pub max_retained_bytes: u64,
    /// Consecutive compaction starvation cycles tolerated before expiry.
    pub compaction_starvation: u32,
}

impl Default for SnapshotLimits {
    fn default() -> Self {
        Self {
            max_open: 256,
            max_age_ms: 60_000,
            max_retained_bytes: 64 * 1024 * 1024,
            compaction_starvation: 3,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SnapshotLimits;

    #[test]
    fn default_limits_match_documented_bounds() {
        let limits = SnapshotLimits::default();
        assert_eq!(limits.max_open, 256);
        assert_eq!(limits.max_age_ms, 60_000);
        assert_eq!(limits.max_retained_bytes, 64 * 1024 * 1024);
        assert_eq!(limits.compaction_starvation, 3);
    }

    #[test]
    fn serde_roundtrip_and_partial_defaults() {
        let limits = SnapshotLimits {
            max_open: 8,
            compaction_starvation: 5,
            ..SnapshotLimits::default()
        };
        let json = sonic_rs::to_string(&limits).unwrap();
        let parsed: SnapshotLimits = sonic_rs::from_str(&json).unwrap();
        assert_eq!(parsed, limits);

        let partial: SnapshotLimits = sonic_rs::from_str(r#"{"max_open":4}"#).unwrap();
        assert_eq!(
            partial,
            SnapshotLimits {
                max_open: 4,
                ..SnapshotLimits::default()
            }
        );
    }
}
