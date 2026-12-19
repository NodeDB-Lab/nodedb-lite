// SPDX-License-Identifier: Apache-2.0

//! Typed source intents and policy context for one document statement.

use crate::engine::strict::key::StrictKey;
use nodedb_physical::physical_plan::{
    ReturningSpec, UpdateValue, UpsertValidTime, ValidTimeChange,
};
use nodedb_sql::types::ResolvedReturning;
use nodedb_types::RlsWriteCheck;

#[derive(Clone, Debug)]
pub(crate) enum DocumentTarget {
    Row,
    DocumentId(String),
    StrictKey(StrictKey),
}

impl From<String> for DocumentTarget {
    fn from(value: String) -> Self {
        Self::DocumentId(value)
    }
}
impl From<&str> for DocumentTarget {
    fn from(value: &str) -> Self {
        Self::DocumentId(value.to_owned())
    }
}

/// One row mutation of a document statement.
///
/// Each `valid_time` is the change the mutation makes to the row's valid
/// interval. The default names no bound and keeps the stored interval.
#[derive(Clone)]
pub(crate) enum DocumentMutation {
    Put {
        id: DocumentTarget,
        body: Vec<u8>,
        valid_time: ValidTimeChange,
    },
    Insert {
        id: DocumentTarget,
        body: Vec<u8>,
        if_absent: bool,
        valid_time: ValidTimeChange,
    },
    Upsert {
        id: DocumentTarget,
        body: Vec<u8>,
        on_conflict_updates: Vec<(String, UpdateValue)>,
        valid_time: UpsertValidTime,
    },
    Update {
        id: DocumentTarget,
        updates: Vec<(String, UpdateValue)>,
        valid_time: ValidTimeChange,
    },
    Delete {
        id: DocumentTarget,
    },
}

impl DocumentMutation {
    pub(crate) fn target(&self) -> &DocumentTarget {
        match self {
            Self::Put { id, .. }
            | Self::Insert { id, .. }
            | Self::Upsert { id, .. }
            | Self::Update { id, .. }
            | Self::Delete { id } => id,
        }
    }

    /// True when the mutation names a valid-time bound.
    pub(crate) fn names_valid_time(&self) -> bool {
        match self {
            Self::Put { valid_time, .. }
            | Self::Insert { valid_time, .. }
            | Self::Update { valid_time, .. } => !valid_time.is_unchanged(),
            Self::Upsert { valid_time, .. } => {
                valid_time.row.is_some() || !valid_time.on_conflict.is_unchanged()
            }
            Self::Delete { .. } => false,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct DocumentWriteOptions<'a> {
    pub(crate) returning: Option<&'a ReturningSpec>,
    pub(crate) sql_returning: Option<&'a ResolvedReturning>,
    pub(crate) read_filters: &'a [u8],
    pub(crate) write_check: &'a RlsWriteCheck,
    pub(crate) command: &'static str,
}

impl DocumentWriteOptions<'static> {
    /// Local embedded SQL has no server policy registry or authenticated principal.
    /// Physical plans carry their explicit policy instead of using this context.
    pub(crate) fn local(command: &'static str) -> Self {
        Self {
            returning: None,
            sql_returning: None,
            read_filters: &[],
            write_check: &RlsWriteCheck::NoPolicyApplies,
            command,
        }
    }
}

impl<'a> DocumentWriteOptions<'a> {
    pub(crate) fn sql(command: &'static str, returning: Option<&'a ResolvedReturning>) -> Self {
        Self::sql_with_rls(command, returning, &RlsWriteCheck::NoPolicyApplies)
    }

    pub(crate) fn sql_with_rls(
        command: &'static str,
        returning: Option<&'a ResolvedReturning>,
        write_check: &'a RlsWriteCheck,
    ) -> Self {
        Self {
            returning: returning.map(|clause| &clause.spec),
            sql_returning: returning,
            read_filters: &[],
            write_check,
            command,
        }
    }
}
