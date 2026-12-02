// SPDX-License-Identifier: Apache-2.0
//! Segment bytes checked against the schema that produced their retained blob.

use nodedb_columnar::reader::SegmentReader;

use super::state::SegmentMeta;
use crate::error::LiteError;

pub(super) fn check_segment_witness(
    collection: &str,
    meta: &SegmentMeta,
    reader: &SegmentReader<'_>,
    profile: u8,
) -> Result<(), LiteError> {
    let footer = reader.footer();
    if reader.row_count() != meta.row_count
        || reader.column_count() != footer.columns.len()
        || footer.profile_tag != profile
        || footer.schema_hash != nodedb_columnar::writer::compute_schema_hash(&meta.written_schema)
        || reader.column_count() != meta.written_schema.columns.len()
        || footer
            .columns
            .iter()
            .zip(&meta.written_schema.columns)
            .any(|(physical, written)| physical.name != written.name)
    {
        return Err(LiteError::Storage {
            detail: format!(
                "columnar segment {} blob {} of '{collection}' contradicts its retained schema witness",
                meta.segment_id, meta.blob_id
            ),
        });
    }
    Ok(())
}
