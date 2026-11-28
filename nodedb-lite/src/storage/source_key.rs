// SPDX-License-Identifier: Apache-2.0

//! Length-prefixed key components of the durable source row keys.

use crate::error::LiteError;

/// Append `value` to `key` as `u32be(len)` ++ `value`. `kind` names the
/// index of the row in the error, and `name` the component.
pub(crate) fn push_component(
    key: &mut Vec<u8>,
    kind: &str,
    name: &str,
    value: &str,
) -> Result<(), LiteError> {
    let length = u32::try_from(value.len()).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: format!(
            "{kind} source {name} has {} bytes, over {}. Use a shorter {name}",
            value.len(),
            u32::MAX
        ),
    })?;
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(value.as_bytes());
    Ok(())
}

/// Read one component [`push_component`] wrote and advance `input` past it.
/// `None` for a truncated or non-UTF-8 component.
pub(crate) fn read_component<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let (length, rest) = input.split_at_checked(4)?;
    let length = usize::try_from(u32::from_be_bytes(length.try_into().ok()?)).ok()?;
    let (value, rest) = rest.split_at_checked(length)?;
    *input = rest;
    std::str::from_utf8(value).ok()
}
