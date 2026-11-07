//! Remove private identities from schema-ordered rows before SQL projection.

use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::nodedb::collection::identity::{load_descriptor, private_storage_index};
use crate::storage::engine::StorageEngine;

pub(super) async fn public_storage_rows<S: StorageEngine>(
    storage: &S,
    collection: &str,
    schema: &ColumnarSchema,
    mut result: QueryResult,
) -> Result<QueryResult, LiteError> {
    let private_index = load_descriptor(storage, collection)
        .await?
        .as_ref()
        .and_then(|descriptor| private_storage_index(descriptor, schema));
    if let Some(private_index) = private_index
        && let Some(column) = schema.columns.get(private_index)
        && result
            .columns
            .get(private_index)
            .is_some_and(|name| name == &column.name)
    {
        let index = private_index;
        result.columns.remove(index);
        for row in &mut result.rows {
            if index < row.len() {
                row.remove(index);
            }
        }
    }
    Ok(result)
}
