// SPDX-License-Identifier: Apache-2.0

//! Integration tests for offline JWKS C-FFI bindings.

use std::ffi::CString;

use nodedb_lite_ffi::*;

const TEST_JWKS: &str = r#"{"keys":[{"kty":"RSA","kid":"ffi-test-rs-1","use":"sig","alg":"RS256","n":"3HvvgiwIRCn1v3eZVQ6wLVY8kB99H--pCPGKQPcwuQiujr_7Tfp9silpN8166YKpn_KFb6zqnPxFeHAilJgFfj0Uby8SYdj05K-FYoiAY5PwlMUQj8nqvh7b8-EYZdHWUX-CSJP3dmxL6nq-u6doM0Q2g3njJcU3Ypgfop6vr3OsgdBSBxju71QT4IVwVrNprJlSMpOXh3dCENFWTz2nZeuaeLQ0_B0GprZo5GqG-sUpmp887gqTPm01NQOJcGjdKd1lVR4gojuj9KcMWRkidlyC-hcBG5pq3lpA9ILRbypo_0OGC8Q7Q4CmnUfCa2hcluHDGsHtkGIqejgmAjhGoQ","e":"AQAB"}]}"#;
const TEST_JWT: &str = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6ImZmaS10ZXN0LXJzLTEifQ.eyJzdWIiOiJmZmktdXNlciIsIm9yZ19pZCI6Im9yZy1mZmkiLCJpc3MiOiJodHRwczovL2lzc3Vlci50ZXN0IiwiYXVkIjoibm9kZWRiLWZmaSIsImV4cCI6MjAwMH0.E2ttHhTVgkctISpoMqcrbWDBQr1SeImZ1WQzvYleHdMMwaEKcfecjIbu98cBcpqywYRPF9CKCbC1S2Bp_RXDoGk-87Fq03rpcqN5bXB-btnEzHNjCP7MM8iBS2C9YZnbDS6P-hgp1QIUMIQpFz6zk-mahB-iBbdBOpFa31ou7QmE3MmGq_mtl5hljt4eVpMUpuwp9K44TnsJjc4v2aE9gPH2McjzqTvfntgId-lUlbLlNo54KIA9XoV3N9q9ggbqauM8zzrF2Yar3tHliCf4P5EtkNGUgrb91uOTE0ZX7tbGwFeRRbbcOm80gy6hUWOBGVym6M1t8HSbFI5bLFpGgg";

#[test]
fn refresh_jwks_and_set_auth_token_from_cached_jwks_round_trip() {
    let path = CString::new(":memory:").unwrap();
    let jwks = CString::new(TEST_JWKS).unwrap();
    let jwt = CString::new(TEST_JWT).unwrap();
    let issuer = CString::new("https://issuer.test").unwrap();
    let wrong_issuer = CString::new("https://other.test").unwrap();
    let audience = CString::new("nodedb-ffi").unwrap();
    let bad_json = CString::new("{bad").unwrap();
    let invalid_utf8 = [0xff_u8, 0x00];

    unsafe {
        assert_eq!(
            nodedb_refresh_jwks_json(std::ptr::null_mut(), jwks.as_ptr(), 1_000),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_set_auth_token_from_cached_jwks(
                std::ptr::null_mut(),
                jwt.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                1_000,
            ),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_set_auth_token_with_jwks(
                std::ptr::null_mut(),
                jwt.as_ptr(),
                jwks.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                1_000,
            ),
            NODEDB_ERR_NULL
        );

        let handle = nodedb_open(path.as_ptr(), std::ptr::null());
        assert!(!handle.is_null());

        // Empty cache fails closed.
        assert_eq!(
            nodedb_set_auth_token_from_cached_jwks(
                handle,
                jwt.as_ptr(),
                issuer.as_ptr(),
                audience.as_ptr(),
                1_000,
            ),
            NODEDB_ERR_FAILED
        );

        // Input validation on refresh and token verification.
        assert_eq!(
            nodedb_refresh_jwks_json(handle, std::ptr::null(), 1_000),
            NODEDB_ERR_NULL
        );
        assert_eq!(
            nodedb_refresh_jwks_json(handle, invalid_utf8.as_ptr().cast(), 1_000),
            NODEDB_ERR_UTF8
        );
        assert_eq!(
            nodedb_refresh_jwks_json(handle, bad_json.as_ptr(), 1_000),
            NODEDB_ERR_FAILED
        );
        assert_eq!(
            nodedb_set_auth_token_from_cached_jwks(
                handle,
                jwt.as_ptr(),
                invalid_utf8.as_ptr().cast(),
                std::ptr::null(),
                1_000,
            ),
            NODEDB_ERR_UTF8
        );

        // Cache JWKS and verify with matching claims, wrong issuer, and expiry.
        assert_eq!(
            nodedb_refresh_jwks_json(handle, jwks.as_ptr(), 1_000),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_set_auth_token_from_cached_jwks(
                handle,
                jwt.as_ptr(),
                issuer.as_ptr(),
                audience.as_ptr(),
                1_500,
            ),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_set_auth_token_from_cached_jwks(
                handle,
                jwt.as_ptr(),
                wrong_issuer.as_ptr(),
                audience.as_ptr(),
                1_500,
            ),
            NODEDB_ERR_FAILED
        );
        assert_eq!(
            nodedb_set_auth_token_from_cached_jwks(
                handle,
                jwt.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                2_000,
            ),
            NODEDB_ERR_FAILED
        );

        // Direct one-shot verification with optional issuer/audience checks.
        assert_eq!(
            nodedb_set_auth_token_with_jwks(
                handle,
                jwt.as_ptr(),
                jwks.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                1_500,
            ),
            NODEDB_OK
        );
        assert_eq!(
            nodedb_set_auth_token_with_jwks(
                handle,
                jwt.as_ptr(),
                jwks.as_ptr(),
                issuer.as_ptr(),
                audience.as_ptr(),
                1_500,
            ),
            NODEDB_OK
        );

        assert_eq!(nodedb_clear_auth_context(handle), NODEDB_OK);
        nodedb_close(handle);
    }
}
