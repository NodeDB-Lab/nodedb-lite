// SPDX-License-Identifier: Apache-2.0
//! The valid interval each row of one local document write takes.
//!
//! A write names a valid-time change per row. A bound the change leaves
//! unnamed keeps the row's current interval. A row with no current version
//! starts from all time. The history version takes the resolved interval,
//! and the row's outbound delta names it when the write names a bound.

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};
use nodedb_sql::types::ValidInterval;
use nodedb_sql::valid_time::ValidTimeWriteError;
use nodedb_types::columnar::schema::TS_VALID_FROM;

use crate::engine::document::history::ops::versioned_get_current;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::remote_intervals::RowIntervals;

/// The resolved valid interval of every row one statement or one
/// transaction block writes.
#[derive(Clone)]
pub(crate) struct RowValidTimes {
    collection: String,
    keeps_history: bool,
    resolved: RowIntervals,
}

impl RowValidTimes {
    /// The ledger of a write to `collection`. `keeps_history` is whether the
    /// write appends history versions.
    pub(crate) fn new(collection: &str, keeps_history: bool) -> Self {
        Self {
            collection: collection.to_owned(),
            keeps_history,
            resolved: RowIntervals::new(),
        }
    }

    /// Resolve the interval row `id` takes from `change`.
    ///
    /// Returns the interval the row's outbound delta names. It is `None`
    /// when the change names no bound. A named bound on a collection that
    /// keeps no history is refused, and so is an empty interval.
    pub(crate) async fn resolve<S: StorageEngine>(
        &mut self,
        storage: &S,
        id: &str,
        change: ValidTimeChange,
    ) -> Result<Option<ValidInterval>, LiteError> {
        if !self.keeps_history {
            if change.is_unchanged() {
                return Ok(None);
            }
            return Err(not_bitemporal(&self.collection));
        }
        let prior = match self.resolved.get(id) {
            Some(&interval) => ValidTimeBounds::from(interval),
            None => versioned_get_current(storage, &self.collection, id)
                .await?
                .map_or(ValidTimeBounds::ALL_TIME, |version| {
                    ValidTimeBounds::from((version.valid_from_ms, version.valid_until_ms))
                }),
        };
        let bounds = change.apply_to(prior).map_err(|empty| {
            LiteError::from(nodedb_sql::SqlError::from(
                ValidTimeWriteError::EmptyInterval {
                    collection: self.collection.clone(),
                    from_ms: empty.from_ms,
                    until_ms: empty.until_ms,
                },
            ))
        })?;
        self.resolved
            .insert(id.to_owned(), (bounds.from_ms, bounds.until_ms));
        if change.is_unchanged() {
            return Ok(None);
        }
        Ok(Some(ValidInterval {
            from_ms: bounds.from_ms,
            until_ms: (bounds.until_ms != i64::MAX).then_some(bounds.until_ms),
        }))
    }

    /// Row `id` is deleted. A later write of it in the statement starts
    /// from all time.
    pub(crate) fn end(&mut self, id: &str) {
        self.all_time(id);
    }

    /// Row `id` is valid for all time, as a whole-document put makes it.
    pub(crate) fn all_time(&mut self, id: &str) {
        if self.keeps_history {
            let all = ValidTimeBounds::ALL_TIME;
            self.resolved
                .insert(id.to_owned(), (all.from_ms, all.until_ms));
        }
    }

    /// The resolved interval of each written row, keyed by row id.
    pub(crate) fn intervals(&self) -> &RowIntervals {
        &self.resolved
    }
}

/// The refusal of a valid time on `collection`, which keeps no history.
pub(crate) fn not_bitemporal(collection: &str) -> LiteError {
    LiteError::from(nodedb_sql::SqlError::from(
        ValidTimeWriteError::NotBitemporal {
            collection: collection.to_owned(),
            column: TS_VALID_FROM.to_owned(),
        },
    ))
}

/// The change an inserted row makes: the interval `bounds` it names. All
/// time names no bound, so a new row stores all time.
pub(crate) fn insert_change(bounds: ValidTimeBounds) -> ValidTimeChange {
    if bounds == ValidTimeBounds::ALL_TIME {
        return ValidTimeChange::default();
    }
    ValidTimeChange::replace_with(bounds)
}

/// The bounds of a plan row interval `interval` on `collection`. An empty
/// interval is refused.
pub(crate) fn plan_bounds(
    collection: &str,
    interval: Option<ValidInterval>,
) -> Result<Option<ValidTimeBounds>, LiteError> {
    let Some(interval) = interval else {
        return Ok(None);
    };
    ValidTimeBounds::from_plan(interval.from_ms, interval.until_ms)
        .map(Some)
        .map_err(|empty| {
            LiteError::from(nodedb_sql::SqlError::from(
                ValidTimeWriteError::EmptyInterval {
                    collection: collection.to_owned(),
                    from_ms: empty.from_ms,
                    until_ms: empty.until_ms,
                },
            ))
        })
}

/// The interval of row `index` from `carried`, one per row of a write of
/// `rows` rows into `collection`. A count that differs is refused.
pub(crate) fn row_entry<T: Copy>(
    collection: &str,
    carried: &[T],
    rows: usize,
    index: usize,
) -> Result<T, LiteError> {
    match carried.get(index) {
        Some(entry) if carried.len() == rows => Ok(*entry),
        Some(_) | None => Err(LiteError::from(nodedb_sql::SqlError::from(
            ValidTimeWriteError::IntervalCountMismatch {
                collection: collection.to_owned(),
                rows,
                intervals: carried.len(),
            },
        ))),
    }
}
