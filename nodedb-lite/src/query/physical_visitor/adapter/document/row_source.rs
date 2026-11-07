// SPDX-License-Identifier: Apache-2.0
//! The source relation of a document copy or join write, as Lite reads it.
//!
//! Lite reads a source collection directly: every row at the source's
//! system-time scope, unchanged. A source that needs a filter, an offset, a
//! column map, a query plan, or rows a coordinator already read is refused,
//! never read in part.

use nodedb_physical::physical_plan::{DocumentPageSource, RowSource};
use nodedb_types::SystemTimeScope;

use crate::error::LiteError;

/// The source an `INSERT ... SELECT` copy reads.
#[derive(Debug)]
pub(super) struct CopySource<'s> {
    pub collection: &'s str,
    /// The most rows the copy takes. `None` copies every row.
    pub limit: Option<usize>,
    pub system_time: SystemTimeScope,
}

/// The source of an `INSERT ... SELECT` copy.
pub(super) fn copy_source<'s>(
    op: &str,
    source: &'s RowSource,
) -> Result<CopySource<'s>, LiteError> {
    let page = plain_page(op, source)?;
    Ok(CopySource {
        collection: page.collection.as_str(),
        limit: page.limit,
        system_time: page.system_time,
    })
}

/// The collection a join write (`UPDATE ... FROM`, `MERGE`) reads every row
/// of, and the system time it reads at. `source_rows` are rows a
/// coordinator read for the Data Plane.
pub(super) fn join_source<'s>(
    op: &str,
    source: &'s RowSource,
    source_rows: Option<&[Vec<u8>]>,
) -> Result<(&'s str, SystemTimeScope), LiteError> {
    if source_rows.is_some() {
        return Err(refuse(op, "coordinator-read source rows"));
    }
    let page = plain_page(op, source)?;
    if page.limit.is_some() {
        return Err(refuse(op, "a source LIMIT"));
    }
    Ok((page.collection.as_str(), page.system_time))
}

/// The page source of `source`, when it reads its rows unchanged.
fn plain_page<'s>(op: &str, source: &'s RowSource) -> Result<&'s DocumentPageSource, LiteError> {
    let page = match source {
        RowSource::DocumentPages(page) => page,
        RowSource::Query(_) => return Err(refuse(op, "a query source")),
    };
    let DocumentPageSource {
        collection: _,
        filters,
        system_time: _,
        offset,
        limit: _,
        column_map,
    } = page;
    if !filters.is_empty() {
        return Err(refuse(op, "a source filter"));
    }
    if *offset != 0 {
        return Err(refuse(op, "a source OFFSET"));
    }
    if !column_map.is_empty() {
        return Err(refuse(op, "a source column map"));
    }
    Ok(page)
}

fn refuse(op: &str, what: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!("{op} with {what} is not supported in Lite"),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{DocumentPageSource, RowSource};
    use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

    use super::{copy_source, join_source};
    use crate::error::LiteError;

    fn page(limit: Option<usize>, filters: Vec<u8>) -> RowSource {
        page_at(limit, filters, SystemTimeScope::Current)
    }

    fn page_at(limit: Option<usize>, filters: Vec<u8>, system_time: SystemTimeScope) -> RowSource {
        RowSource::DocumentPages(DocumentPageSource {
            collection: QualifiedCollection::from_stored(DatabaseId::DEFAULT, "src".to_string())
                .expect("a bare name is stored form for the default database"),
            filters,
            system_time,
            offset: 0,
            limit,
            column_map: Vec::new(),
        })
    }

    #[test]
    fn a_whole_collection_copy_reads_its_collection_and_limit() {
        let source = page(Some(3), Vec::new());
        let copy = copy_source("InsertSelect", &source).expect("plain page");
        assert_eq!(copy.collection, "src");
        assert_eq!(copy.limit, Some(3));
        assert_eq!(copy.system_time, SystemTimeScope::Current);
    }

    #[test]
    fn a_filtered_source_is_refused() {
        let source = page(None, vec![0x90]);
        let err = copy_source("InsertSelect", &source).expect_err("filter refused");
        assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
    }

    #[test]
    fn an_as_of_source_carries_its_cut() {
        let source = page_at(None, Vec::new(), SystemTimeScope::AsOf(1_000));
        let copy = copy_source("InsertSelect", &source).expect("AS OF source");
        assert_eq!(copy.system_time, SystemTimeScope::AsOf(1_000));
        let (_, scope) = join_source("Merge", &source, None).expect("AS OF join source");
        assert_eq!(scope, SystemTimeScope::AsOf(1_000));
    }

    #[test]
    fn a_join_source_refuses_a_limit_and_coordinator_rows() {
        let limited = page(Some(1), Vec::new());
        assert!(join_source("Merge", &limited, None).is_err());
        let whole = page(None, Vec::new());
        assert!(join_source("Merge", &whole, Some(&[])).is_err());
        assert_eq!(
            join_source("Merge", &whole, None).expect("whole"),
            ("src", SystemTimeScope::Current)
        );
    }
}
