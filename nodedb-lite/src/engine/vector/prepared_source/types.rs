// SPDX-License-Identifier: Apache-2.0
//! Ordered vector mutations.
#[derive(Clone)]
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
}
