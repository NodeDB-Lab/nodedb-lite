// SPDX-License-Identifier: Apache-2.0

//! Exact collection and field ownership for resident full-text indexes.

use nodedb_fts::IndexScope;

/// One collection's whole-document index or one named field index.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FtsIndexKey {
    collection: String,
    field: String,
}

impl FtsIndexKey {
    /// Address the whole-document index when `field` is empty.
    pub fn new(collection: &str, field: &str) -> Self {
        Self {
            collection: collection.to_owned(),
            field: field.to_owned(),
        }
    }

    pub fn collection(&self) -> &str {
        &self.collection
    }

    pub fn field(&self) -> &str {
        &self.field
    }

    pub fn scope(&self) -> IndexScope<'_> {
        IndexScope::from_key(&self.collection, &self.field)
    }

    /// UTF-8 bytes retained by this identity's two names.
    pub(crate) fn name_bytes(&self) -> usize {
        self.collection.len().saturating_add(self.field.len())
    }
}

impl std::fmt::Display for FtsIndexKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "collection {:?}, field {:?}",
            self.collection, self.field
        )
    }
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
