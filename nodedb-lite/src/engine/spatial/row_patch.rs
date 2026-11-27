// SPDX-License-Identifier: Apache-2.0
//! The R-tree entries a patch of a stored row changes.
//!
//! A patch that changes a GEOMETRY column indexes the new geometry before
//! the row write, under the guard of its SRID check, as a strict insert
//! does through `PendingGeometries`. A concurrent writer in another SRID is
//! then refused, never the patched row. A column the patch clears leaves
//! the R-tree once the row is stored. A write that fails or is cancelled
//! puts the old entries back.

use std::sync::Mutex;

use nodedb_crs::CrsContext;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::geometry::SridGeometry;
use nodedb_types::value::Value;

use crate::engine::index_integration::{index_geometries, row_geometries};
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;

use super::SpatialIndexManager;

/// The changed spatial entries of a patched row, indexed before its write.
/// Dropped before [`Self::keep`], it restores the entries the row held.
pub(crate) struct PendingGeometryPatch<'a> {
    spatial: &'a Mutex<SpatialIndexManager>,
    collection: &'a str,
    row_id: &'a str,
    /// Each field indexed ahead of the write, with the geometry it held
    /// before. `None` when it held none.
    restore: Vec<(&'a str, Option<SridGeometry>)>,
    /// Each changed field that holds no geometry after the patch.
    cleared: Vec<&'a str>,
    crs: CrsContext<'static>,
    /// The patch's system-time ordinal. Every entry it changes stamps it.
    ordinal: i64,
    kept: bool,
}

/// One patch of a stored row, as its R-tree entries see it.
pub(crate) struct GeometryPatch<'a, 'v> {
    pub(crate) collection: &'a str,
    pub(crate) row_id: &'a str,
    /// The column definitions, in schema order.
    pub(crate) columns: &'a [ColumnDef],
    /// The row before the patch, in schema order.
    pub(crate) old: &'v [Value],
    /// The row after the patch, in schema order.
    pub(crate) new: &'v [Value],
    /// The patch's system-time ordinal, drawn under its write admission.
    pub(crate) ordinal: i64,
}

impl<'a> PendingGeometryPatch<'a> {
    /// Index the GEOMETRY columns whose value differs between the patch's
    /// `old` and `new` rows.
    ///
    /// Fails with `MixedSrid` or `DataException` as [`index_geometries`]
    /// and [`row_geometries`] do. A refusal changes no index.
    pub(crate) fn index(
        patch: GeometryPatch<'a, '_>,
        spatial: &'a Mutex<SpatialIndexManager>,
        crs: CrsContext<'static>,
    ) -> Result<Self, LiteError> {
        let GeometryPatch {
            collection,
            row_id,
            columns,
            old,
            new,
            ordinal,
        } = patch;
        let changed: Vec<&'a str> = columns
            .iter()
            .zip(old.iter().zip(new))
            .filter(|(col, (before, after))| {
                matches!(col.column_type, ColumnType::Geometry) && before != after
            })
            .map(|(col, _)| col.name.as_str())
            .collect();
        let mut pending = Self {
            spatial,
            collection,
            row_id,
            restore: Vec::new(),
            cleared: Vec::new(),
            crs,
            ordinal,
            kept: true,
        };
        if changed.is_empty() {
            return Ok(pending);
        }
        let before = row_geometries(columns, old, &pending.crs)?;
        let after: Vec<(&'a str, SridGeometry)> = row_geometries(columns, new, &pending.crs)?
            .into_iter()
            .filter(|(field, _)| changed.contains(field))
            .collect();
        index_geometries(
            collection,
            row_id,
            &after,
            &mut spatial.lock_or_recover(),
            &pending.crs,
            ordinal,
        )?;
        for field in changed {
            match after.iter().find(|(f, _)| *f == field) {
                Some(_) => {
                    let held = before
                        .iter()
                        .find(|(f, _)| *f == field)
                        .map(|(_, geom)| geom.clone());
                    pending.restore.push((field, held));
                }
                None => pending.cleared.push(field),
            }
        }
        pending.kept = false;
        Ok(pending)
    }

    /// Keep the new entries and remove the cleared ones: the row is stored.
    pub(crate) fn keep(mut self) {
        self.kept = true;
        if self.cleared.is_empty() {
            return;
        }
        let mut spatial = self.spatial.lock_or_recover();
        for field in &self.cleared {
            spatial.remove_document(self.collection, field, self.row_id, self.ordinal);
        }
    }
}

impl Drop for PendingGeometryPatch<'_> {
    fn drop(&mut self) {
        if self.kept {
            return;
        }
        let mut spatial = self.spatial.lock_or_recover();
        for (field, held) in &self.restore {
            // The patch's own entry ends at its start and keeps no history.
            let Some(geom) = held else {
                spatial.remove_document(self.collection, field, self.row_id, self.ordinal);
                continue;
            };
            // The old geometry held its entry under the same tree SRID, so
            // the restore passes the check it passed before. Its entry
            // returns at the patch's ordinal, where the patch ended it.
            if let Err(e) = spatial.index_document(
                self.collection,
                field,
                self.row_id,
                geom,
                &self.crs,
                self.ordinal,
            ) {
                tracing::warn!(
                    collection = self.collection,
                    field = *field,
                    row = self.row_id,
                    error = %e,
                    "restoring the R-tree entry of a failed patch"
                );
            }
        }
    }
}
