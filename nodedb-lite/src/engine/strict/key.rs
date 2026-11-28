// SPDX-License-Identifier: Apache-2.0

//! Complete typed primary keys and ordered, self-delimiting storage identities.

use nodedb_types::Value;

use super::engine::{CollectionState, StrictEngine, strict_err_to_lite};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

const MAGIC: &[u8] = b"\xffSK";

/// Exact collection authority prefix, independent of identifier punctuation.
pub(crate) fn collection_prefix(collection: &str) -> Vec<u8> {
    let mut bytes = b"\xffSC".to_vec();
    for byte in collection.bytes() {
        if byte == 0 {
            bytes.extend_from_slice(&[0, 255]);
        } else {
            bytes.push(byte);
        }
    }
    bytes.extend_from_slice(&[0, 1]);
    bytes
}

/// The encoded primary key of a storage `key` of `collection`: the bytes
/// after its collection prefix. `key` must start with that prefix.
#[cfg(test)]
pub(super) fn key_tail<'a>(collection: &str, key: &'a [u8]) -> &'a [u8] {
    let zeros = collection.bytes().filter(|byte| *byte == 0).count();
    // Prefix: 3 magic bytes, the name with each 0 doubled, 2 closing bytes.
    &key[3 + collection.len() + zeros + 2..]
}

pub(super) fn collection_of_key(key: &[u8]) -> Option<String> {
    let tail = key.strip_prefix(b"\xffSC")?;
    let mut name = Vec::new();
    let mut index = 0;
    while let Some(&byte) = tail.get(index) {
        index += 1;
        if byte != 0 {
            name.push(byte);
            continue;
        }
        match *tail.get(index)? {
            1 => return String::from_utf8(name).ok(),
            255 => {
                name.push(0);
                index += 1;
            }
            _ => return None,
        }
    }
    None
}

/// Complete schema-ordered primary-key cells, normalized through the tuple codec.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StrictKey(Vec<Value>);

impl StrictKey {
    pub(crate) fn values(&self) -> &[Value] {
        &self.0
    }

    pub(crate) fn to_value(&self) -> Value {
        match self.0.as_slice() {
            [value] => value.clone(),
            values => Value::Array(values.to_vec()),
        }
    }

    pub(crate) fn storage_id(&self) -> Result<String, LiteError> {
        Ok(crate::index::key::doc_id_of_key(&self.encoded()?))
    }

    pub(crate) fn encoded(&self) -> Result<Vec<u8>, LiteError> {
        let mut bytes = MAGIC.to_vec();
        for value in &self.0 {
            encode_component(&mut bytes, value)?;
        }
        Ok(bytes)
    }
}

impl CollectionState {
    pub(super) fn key_from_row(&self, values: &[Value]) -> Result<StrictKey, LiteError> {
        let cells = self
            .pk_indices
            .iter()
            .map(|&index| {
                values
                    .get(index)
                    .cloned()
                    .ok_or_else(|| LiteError::BadRequest {
                        detail: format!(
                            "strict row omits primary-key column '{}'",
                            self.schema.columns[index].name
                        ),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.normalize_key(&cells)
    }

    pub(super) fn key_from_value(&self, value: &Value) -> Result<StrictKey, LiteError> {
        if self.pk_indices.len() == 1 {
            return self.normalize_key(std::slice::from_ref(value));
        }
        let Value::Array(values) = value else {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "strict primary key requires {} schema-ordered cells in Value::Array; supply every primary-key column",
                    self.pk_indices.len()
                ),
            });
        };
        self.normalize_key(values)
    }

    fn normalize_key(&self, values: &[Value]) -> Result<StrictKey, LiteError> {
        if self.pk_indices.is_empty() || values.len() != self.pk_indices.len() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "strict primary key has {} cells, expected {}; supply every primary-key column",
                    values.len(),
                    self.pk_indices.len()
                ),
            });
        }
        for (&index, value) in self.pk_indices.iter().zip(values) {
            if matches!(value, Value::Null) {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "primary-key column '{}' cannot be NULL",
                        self.schema.columns[index].name
                    ),
                });
            }
        }
        let tuple = self
            .key_encoder
            .encode(values)
            .map_err(strict_err_to_lite)?;
        let values = self
            .key_decoder
            .extract_all(&tuple)
            .map_err(strict_err_to_lite)?;
        Ok(StrictKey(values))
    }

    pub(super) fn storage_key(
        &self,
        collection: &str,
        values: &[Value],
    ) -> Result<Vec<u8>, LiteError> {
        self.storage_key_for_key(collection, &self.key_from_row(values)?)
    }

    pub(super) fn storage_key_from_pk(
        &self,
        collection: &str,
        value: &Value,
    ) -> Result<Vec<u8>, LiteError> {
        self.storage_key_for_key(collection, &self.key_from_value(value)?)
    }

    pub(super) fn storage_key_for_key(
        &self,
        collection: &str,
        key: &StrictKey,
    ) -> Result<Vec<u8>, LiteError> {
        let canonical = self.normalize_key(key.values())?;
        let mut bytes = collection_prefix(collection);
        bytes.extend_from_slice(&canonical.encoded()?);
        Ok(bytes)
    }
}

impl<S: StorageEngine> StrictEngine<S> {
    pub(crate) fn key_from_row(
        &self,
        collection: &str,
        values: &[Value],
    ) -> Result<StrictKey, LiteError> {
        self.get_state(collection)?.key_from_row(values)
    }

    pub(crate) fn key_from_value(
        &self,
        collection: &str,
        value: &Value,
    ) -> Result<StrictKey, LiteError> {
        self.get_state(collection)?.key_from_value(value)
    }

    pub(crate) fn storage_id_for_row(
        &self,
        collection: &str,
        values: &[Value],
    ) -> Result<String, LiteError> {
        self.key_from_row(collection, values)?.storage_id()
    }

    #[cfg(test)]
    pub(crate) fn storage_id_for_key(
        &self,
        collection: &str,
        value: &Value,
    ) -> Result<String, LiteError> {
        self.key_from_value(collection, value)?.storage_id()
    }
}

fn encode_component(out: &mut Vec<u8>, value: &Value) -> Result<(), LiteError> {
    let mut payload = Vec::new();
    let tag = match value {
        Value::Null => {
            return Err(LiteError::BadRequest {
                detail: "strict primary key cannot be NULL".into(),
            });
        }
        Value::Bool(value) => {
            payload.push(u8::from(*value));
            1
        }
        Value::Integer(value) => {
            signed(&mut payload, *value);
            2
        }
        Value::Float(value) => {
            let value = if *value == 0.0 {
                0.0
            } else if value.is_nan() {
                f64::NAN
            } else {
                *value
            };
            let bits = value.to_bits();
            let ordered = if bits >> 63 == 1 {
                !bits
            } else {
                bits ^ (1 << 63)
            };
            payload.extend_from_slice(&ordered.to_be_bytes());
            3
        }
        Value::String(value) => {
            payload.extend_from_slice(value.as_bytes());
            4
        }
        Value::Bytes(value) => {
            payload.extend_from_slice(value);
            5
        }
        Value::Uuid(value) => {
            payload.extend_from_slice(value.as_bytes());
            8
        }
        Value::Ulid(value) => {
            payload.extend_from_slice(value.as_bytes());
            9
        }
        Value::DateTime(value) => {
            signed(&mut payload, value.micros);
            10
        }
        Value::NaiveDateTime(value) => {
            signed(&mut payload, value.micros);
            11
        }
        Value::Duration(value) => {
            signed(&mut payload, value.micros);
            12
        }
        Value::Decimal(value) => {
            encode_decimal(&mut payload, value.normalize());
            13
        }
        other => {
            payload = zerompk::to_msgpack_vec(other).map_err(|error| LiteError::Serialization {
                detail: format!("encode strict primary-key component: {error}"),
            })?;
            20
        }
    };
    out.push(tag);
    for byte in payload {
        if byte == 0 {
            out.extend_from_slice(&[0, 255]);
        } else {
            out.push(byte);
        }
    }
    out.extend_from_slice(&[0, 1]);
    Ok(())
}

fn signed(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&((value as u64) ^ (1 << 63)).to_be_bytes());
}

fn encode_decimal(out: &mut Vec<u8>, value: rust_decimal::Decimal) {
    if value.is_zero() {
        out.push(1);
        return;
    }
    let negative = value.is_sign_negative();
    out.push(if negative { 0 } else { 2 });
    let digits = value.mantissa().unsigned_abs().to_string();
    // A 96-bit mantissa has at most 29 digits and a scale between 0 and 28.
    let exponent = (digits.len() as i32 - value.scale() as i32 + 28) as u8;
    let mut magnitude = Vec::with_capacity(30);
    magnitude.push(exponent);
    magnitude.extend_from_slice(digits.as_bytes());
    magnitude.resize(30, b'0');
    out.extend(
        magnitude
            .into_iter()
            .map(|byte| if negative { !byte } else { byte }),
    );
}
