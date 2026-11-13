// SPDX-License-Identifier: Apache-2.0
//! Ordered vector mutations.
pub(crate) enum VectorSourceMutation {
    Upsert {
        document_id: String,
        vector: Vec<f32>,
        ordinal: i64,
    },
    Delete {
        document_id: String,
        ordinal: i64,
    },
}
impl VectorSourceMutation {
    pub(crate) fn document_id(&self) -> &str {
        match self {
            Self::Upsert { document_id, .. } | Self::Delete { document_id, .. } => document_id,
        }
    }
    pub(crate) fn ordinal(&self) -> i64 {
        match self {
            Self::Upsert { ordinal, .. } | Self::Delete { ordinal, .. } => *ordinal,
        }
    }
}
