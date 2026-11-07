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
    kept: bool,
}

impl<'a> PendingGeometryPatch<'a> {
    /// Index the GEOMETRY columns whose value differs between `old` and
    /// `new`, both in schema order of `columns`.
    ///
    /// Fails with `MixedSrid` or `DataException` as [`index_geometries`]
    /// and [`row_geometries`] do. A refusal changes no index.
    pub(crate) fn index(
        collection: &'a str,
        row_id: &'a str,
        columns: &'a [ColumnDef],
        old: &[Value],
        new: &[Value],
        spatial: &'a Mutex<SpatialIndexManager>,
        crs: CrsContext<'static>,
    ) -> Result<Self, LiteError> {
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
            spatial.remove_document(self.collection, field, self.row_id);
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
            let Some(geom) = held else {
                spatial.remove_document(self.collection, field, self.row_id);
                continue;
            };
            // The old geometry held its entry under the same tree SRID, so
            // the restore passes the check it passed before.
            if let Err(e) =
                spatial.index_document(self.collection, field, self.row_id, geom, &self.crs)
            {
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
