// SPDX-License-Identifier: Apache-2.0

//! Strict RFC 4648 base64url (unpadded) decoding and test encoding helpers.

/// Decode an unpadded RFC 4648 base64url string.
///
/// Rejects padding (`=`), standard base64 chars (`+`, `/`), whitespace,
/// lengths with `len % 4 == 1`, and non-zero trailing bits.
pub(super) fn base64url_decode(input: &str) -> Result<Vec<u8>, ()> {
    let bytes = input.as_bytes();
    let rem = bytes.len() % 4;
    if rem == 1 {
        return Err(());
    }

    let mut out = Vec::with_capacity((bytes.len() / 4) * 3 + rem.saturating_sub(1));
    let (chunks, tail) = bytes.as_chunks::<4>();
    for chunk in chunks {
        let a = decode_b64u_char(chunk[0])?;
        let b = decode_b64u_char(chunk[1])?;
        let c = decode_b64u_char(chunk[2])?;
        let d = decode_b64u_char(chunk[3])?;
        out.push((a << 2) | (b >> 4));
        out.push(((b & 0x0f) << 4) | (c >> 2));
        out.push(((c & 0x03) << 6) | d);
    }
    match tail.len() {
        0 => {}
        2 => {
            let a = decode_b64u_char(tail[0])?;
            let b = decode_b64u_char(tail[1])?;
            if (b & 0x0f) != 0 {
                return Err(());
            }
            out.push((a << 2) | (b >> 4));
        }
        3 => {
            let a = decode_b64u_char(tail[0])?;
            let b = decode_b64u_char(tail[1])?;
            let c = decode_b64u_char(tail[2])?;
            if (c & 0x03) != 0 {
                return Err(());
            }
            out.push((a << 2) | (b >> 4));
            out.push(((b & 0x0f) << 4) | (c >> 2));
        }
        _ => return Err(()),
    }

    Ok(out)
}

fn decode_b64u_char(b: u8) -> Result<u8, ()> {
    match b {
        b'A'..=b'Z' => Ok(b - b'A'),
        b'a'..=b'z' => Ok(b - b'a' + 26),
        b'0'..=b'9' => Ok(b - b'0' + 52),
        b'-' => Ok(62),
        b'_' => Ok(63),
        _ => Err(()),
    }
}

#[cfg(test)]
pub(super) fn base64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    let (chunks, tail) = input.as_chunks::<3>();
    for c in chunks {
        let n = (u32::from(c[0]) << 16) | (u32::from(c[1]) << 8) | u32::from(c[2]);
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push(TABLE[(n & 0x3f) as usize] as char);
    }
    match tail.len() {
        1 => {
            let n = u32::from(tail[0]) << 16;
            out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        }
        2 => {
            let n = (u32::from(tail[0]) << 16) | (u32::from(tail[1]) << 8);
            out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        }
        _ => {}
    }
    out
}
