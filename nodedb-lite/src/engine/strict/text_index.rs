// SPDX-License-Identifier: Apache-2.0

//! Text mutations from committed strict history intervals.

use std::sync::Arc;

use super::engine::StrictEngine;
use crate::engine::fts::FtsState;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> StrictEngine<S> {
    pub(crate) fn set_text_state(&self, text: Arc<FtsState>) {
        let _ = self.text.set(text);
    }
}
