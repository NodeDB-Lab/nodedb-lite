// SPDX-License-Identifier: Apache-2.0

//! Typed source intents and policy context for one document statement.

use crate::engine::strict::key::StrictKey;
use nodedb_physical::physical_plan::{ReturningSpec, UpdateValue};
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

#[derive(Clone)]
pub(crate) enum DocumentMutation {
    Put {
        id: DocumentTarget,
        body: Vec<u8>,
    },
    Insert {
        id: DocumentTarget,
        body: Vec<u8>,
        if_absent: bool,
    },
    Upsert {
        id: DocumentTarget,
        body: Vec<u8>,
        on_conflict_updates: Vec<(String, UpdateValue)>,
    },
    Update {
        id: DocumentTarget,
        updates: Vec<(String, UpdateValue)>,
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
        Self {
            returning: returning.map(|clause| &clause.spec),
            sql_returning: returning,
            read_filters: &[],
            write_check: &RlsWriteCheck::NoPolicyApplies,
            command,
        }
    }
}
