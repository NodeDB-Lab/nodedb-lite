// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `JwksCache`, `JwksFetcher`, URL validation, and `NodeDbLite` JWKS helpers.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};

use crate::error::LiteError;
use crate::{NodeDbLite, PagedbStorageMem};

use super::base64url::base64url_encode;
use super::jwks_cache::{
    DEFAULT_JWKS_STALE_GRACE_SECS, DEFAULT_JWKS_TTL_SECS, JwksCache, JwksFetcher,
    MAX_JWKS_RESPONSE_BYTES, validate_jwks_url,
};

const TEST_JWKS_URL: &str = "https://auth.nodedb.dev/.well-known/jwks.json";

fn generate_es256_pair(kid: &str) -> (EcdsaKeyPair, String) {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
        .expect("generate ES256 keypair");
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
        .expect("load ES256 keypair");
    let pub_bytes = pair.public_key().as_ref();
    let x = base64url_encode(&pub_bytes[1..33]);
    let y = base64url_encode(&pub_bytes[33..65]);
    let jwks = format!(
        r#"{{"keys":[{{"kty":"EC","crv":"P-256","kid":"{kid}","use":"sig","alg":"ES256","x":"{x}","y":"{y}"}}]}}"#
    );
    (pair, jwks)
}

fn sign_es256(pair: &EcdsaKeyPair, kid: &str, sub: &str, exp: i64) -> String {
    let rng = SystemRandom::new();
    let h = base64url_encode(format!(r#"{{"alg":"ES256","typ":"JWT","kid":"{kid}"}}"#).as_bytes());
    let p = base64url_encode(format!(r#"{{"sub":"{sub}","exp":{exp}}}"#).as_bytes());
    let input = format!("{h}.{p}");
    let sig = pair.sign(&rng, input.as_bytes()).expect("sign ES256");
    format!("{input}.{}", base64url_encode(sig.as_ref()))
}

struct MockFetcher {
    calls: AtomicUsize,
    responses: Mutex<VecDeque<Result<String, LiteError>>>,
}

impl MockFetcher {
    fn new(responses: Vec<Result<String, LiteError>>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            responses: Mutex::new(responses.into()),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl JwksFetcher for MockFetcher {
    fn fetch_jwks_json(&self, url: &str) -> Result<String, LiteError> {
        assert_eq!(url, TEST_JWKS_URL);
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.responses
            .lock()
            .expect("lock responses")
            .pop_front()
            .unwrap_or_else(|| {
                Err(LiteError::Internal {
                    detail: "no mock response queued".into(),
                })
            })
    }
}

#[test]
fn defaults_clamping_ttl_expiry_and_grace_window() {
    let default_cache = JwksCache::default();
    assert!(default_cache.is_expired(1_000));
    assert!(default_cache.needs_refresh(1_000));
    assert!(!default_cache.is_within_grace(1_000));
    assert_eq!(default_cache.fetched_at_secs(), None);
    assert_eq!(default_cache.last_error(), None);
    assert_eq!(DEFAULT_JWKS_TTL_SECS, 300);
    assert_eq!(DEFAULT_JWKS_STALE_GRACE_SECS, 86_400);

    // Clamping: ttl_secs <= 0 becomes 1, stale_grace_secs < 0 becomes 0.
    let (pair, jwks) = generate_es256_pair("k1");
    let jwt = sign_es256(&pair, "k1", "alice", 10_000);
    let mut clamped = JwksCache::new(0, -50);
    clamped.update_from_jwks_json(&jwks, 100).expect("load");
    assert!(!clamped.is_expired(100));
    assert!(clamped.is_expired(101));
    assert!(clamped.is_within_grace(100));
    assert!(!clamped.is_within_grace(101));

    // Normal TTL + grace window.
    let mut cache = JwksCache::new(60, 120);
    cache.update_from_jwks_json(&jwks, 1_000).expect("load");
    assert_eq!(cache.fetched_at_secs(), Some(1_000));
    assert!(!cache.is_expired(1_059));
    assert!(cache.is_expired(1_060));
    assert!(cache.needs_refresh(1_060));
    assert!(cache.is_within_grace(1_179));
    assert!(!cache.is_within_grace(1_180));

    // Accepted inside grace window past TTL.
    let ctx = cache
        .verify_token_to_auth_context(&jwt, None, None, 1_179)
        .expect("accepted within grace window");
    assert_eq!(ctx.sub.as_deref(), Some("alice"));

    // Hard fail-closed past ttl + stale_grace.
    assert!(matches!(
        cache.verify_token_to_auth_context(&jwt, None, None, 1_180),
        Err(LiteError::AuthorizationDenied { .. })
    ));
}

#[test]
fn failed_refresh_preserves_previous_keys_and_records_last_error() {
    let (pair, jwks) = generate_es256_pair("k1");
    let jwt = sign_es256(&pair, "k1", "bob", 5_000);
    let mut cache = JwksCache::new(300, 600);
    cache.update_from_jwks_json(&jwks, 1_000).expect("seed");

    assert!(cache.update_from_jwks_json("{not json", 1_100).is_err());
    assert_eq!(cache.fetched_at_secs(), Some(1_000));
    assert!(cache.last_error().is_some());

    // Empty keys rejected without dropping previous verifier.
    assert!(
        cache
            .update_from_jwks_json(r#"{"keys":[]}"#, 1_200)
            .is_err()
    );
    assert_eq!(cache.fetched_at_secs(), Some(1_000));
    assert!(cache.last_error().is_some());

    // Oversized JWKS payload rejected without dropping previous verifier.
    let oversized = " ".repeat(MAX_JWKS_RESPONSE_BYTES + 1);
    assert!(matches!(
        cache.update_from_jwks_json(&oversized, 1_250),
        Err(LiteError::BadRequest { .. })
    ));
    assert_eq!(cache.fetched_at_secs(), Some(1_000));
    assert!(cache.last_error().is_some());

    // Previous key still verifies cleanly.
    let ctx = cache
        .verify_token_to_auth_context(&jwt, None, None, 1_300)
        .expect("previous key preserved");
    assert_eq!(ctx.sub.as_deref(), Some("bob"));

    // Subsequent valid refresh clears last_error and advances fetched_at_secs.
    cache
        .update_from_jwks_json(&jwks, 1_400)
        .expect("recover with valid jwks");
    assert_eq!(cache.fetched_at_secs(), Some(1_400));
    assert_eq!(cache.last_error(), None);
}

#[test]
fn verify_with_refresh_handles_rotation_and_offline_grace() {
    let (pair1, jwks1) = generate_es256_pair("k1");
    let (pair2, jwks2) = generate_es256_pair("k2");
    let jwt1 = sign_es256(&pair1, "k1", "u1", 10_000);
    let jwt2 = sign_es256(&pair2, "k2", "u2", 10_000);
    let jwt_unknown = sign_es256(&pair2, "k-never", "u3", 10_000);

    let mut cache = JwksCache::new(300, 600);
    cache.update_from_jwks_json(&jwks1, 1_000).expect("seed k1");

    // Fresh cache + known kid: zero fetches.
    let no_fetch = MockFetcher::new(vec![]);
    let ctx = cache
        .verify_with_refresh(&jwt1, TEST_JWKS_URL, &no_fetch, None, None, 1_100)
        .expect("fresh cache hit");
    assert_eq!(ctx.sub.as_deref(), Some("u1"));
    assert_eq!(no_fetch.call_count(), 0);

    // Fresh cache + unknown kid: triggers exactly one on-demand refresh and verifies rotated key.
    let rotate_fetcher = MockFetcher::new(vec![Ok(jwks2.clone())]);
    let ctx = cache
        .verify_with_refresh(&jwt2, TEST_JWKS_URL, &rotate_fetcher, None, None, 1_150)
        .expect("rotated key verified");
    assert_eq!(ctx.sub.as_deref(), Some("u2"));
    assert_eq!(rotate_fetcher.call_count(), 1);
    assert_eq!(cache.fetched_at_secs(), Some(1_150));

    // Still-unknown kid after one forced refresh: fetches only once, fails closed.
    let still_missing = MockFetcher::new(vec![Ok(jwks2.clone())]);
    let err = cache
        .verify_with_refresh(
            &jwt_unknown,
            TEST_JWKS_URL,
            &still_missing,
            None,
            None,
            1_160,
        )
        .expect_err("unknown kid must fail closed");
    assert!(matches!(err, LiteError::AuthorizationDenied { .. }));
    assert_eq!(still_missing.call_count(), 1);

    // Expired TTL + network failure within grace: falls back to cached keys and records error.
    let offline_fetcher = MockFetcher::new(vec![Err(LiteError::Sync {
        detail: "network unreachable".into(),
    })]);
    let ctx = cache
        .verify_with_refresh(&jwt2, TEST_JWKS_URL, &offline_fetcher, None, None, 1_600)
        .expect("fallback within grace window");
    assert_eq!(ctx.sub.as_deref(), Some("u2"));
    assert_eq!(offline_fetcher.call_count(), 1);
    assert!(cache.last_error().is_some());

    // Past ttl + stale_grace + network failure: fails closed.
    let expired_fetcher = MockFetcher::new(vec![Err(LiteError::Sync {
        detail: "still offline".into(),
    })]);
    let err = cache
        .verify_with_refresh(&jwt2, TEST_JWKS_URL, &expired_fetcher, None, None, 2_100)
        .expect_err("past grace window must fail closed");
    assert!(matches!(err, LiteError::AuthorizationDenied { .. }));
    assert_eq!(expired_fetcher.call_count(), 1);
}

#[test]
fn refresh_from_fetcher_enforces_response_size_bound() {
    let (pair, jwks) = generate_es256_pair("k1");
    let jwt = sign_es256(&pair, "k1", "u1", 10_000);
    let mut cache = JwksCache::new(300, 600);
    cache.update_from_jwks_json(&jwks, 1_000).expect("seed");

    let oversized = "x".repeat(MAX_JWKS_RESPONSE_BYTES + 1);
    let fetcher = MockFetcher::new(vec![Ok(oversized)]);
    let err = cache
        .refresh_from_fetcher(TEST_JWKS_URL, &fetcher, 1_500)
        .expect_err("oversized response rejected");
    assert!(matches!(err, LiteError::BadRequest { .. }));
    assert_eq!(cache.fetched_at_secs(), Some(1_000));
    assert!(cache.last_error().is_some());

    let ctx = cache
        .verify_token_to_auth_context(&jwt, None, None, 1_500)
        .expect("cached key still usable");
    assert_eq!(ctx.sub.as_deref(), Some("u1"));
}

#[test]
fn validate_jwks_url_enforces_https_loopback_and_sanitation() {
    assert!(validate_jwks_url("https://auth.example.com/.well-known/jwks.json", false).is_ok());
    assert!(validate_jwks_url("https://auth.example.com:8443/jwks", false).is_ok());
    assert!(validate_jwks_url("https://[::1]/jwks", false).is_ok());

    assert!(validate_jwks_url("http://auth.example.com/jwks", false).is_err());
    assert!(validate_jwks_url("http://auth.example.com/jwks", true).is_err());
    assert!(validate_jwks_url("http://127.0.0.1.evil.com/jwks", true).is_err());

    for loopback in [
        "http://localhost/jwks",
        "http://localhost:8080/jwks",
        "http://127.0.0.1:8080/jwks",
        "http://[::1]:8080/jwks",
    ] {
        assert!(
            validate_jwks_url(loopback, false).is_err(),
            "{loopback} must be rejected when allow_loopback_http is false"
        );
        assert!(
            validate_jwks_url(loopback, true).is_ok(),
            "{loopback} must be allowed when allow_loopback_http is true"
        );
    }

    for bad in [
        "",
        "ftp://auth.example.com/jwks",
        "javascript:alert(1)",
        "https://",
        "https://user:pass@auth.example.com/jwks",
        "https://user@localhost/jwks",
        "https://auth.example.com/jwks with space",
        "https://auth.example.com/jwks\nX-Test: 1",
        "https://auth.example.com/jwks\r",
        "https://auth.example.com/jwks\t",
        "https://auth.example.com/jwks\0",
        "https://auth.example.com\\@evil.com/jwks",
        "https://auth.example.com:abc/jwks",
        "https://auth.example.com:0/jwks",
        "https://[::1]:abc/jwks",
        "https://[]/jwks",
        "http://[]/jwks",
    ] {
        assert!(validate_jwks_url(bad, true).is_err(), "{bad:?} must fail");
    }
}

#[tokio::test]
async fn node_db_lite_jwks_cache_end_to_end() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    let (pair1, jwks1) = generate_es256_pair("k1");
    let (pair2, jwks2) = generate_es256_pair("k2");
    let jwt1 = sign_es256(&pair1, "k1", "cached-user", 5_000);
    let jwt2 = sign_es256(&pair2, "k2", "rotated-user", 5_000);

    db.configure_jwks_cache(60, 120);
    assert!(db.jwks_needs_refresh(1_000));

    db.refresh_jwks_json(&jwks1, 1_000).expect("refresh");
    assert!(!db.jwks_needs_refresh(1_059));
    assert!(db.jwks_needs_refresh(1_060));

    let ctx = db
        .set_auth_token_from_cached_jwks(&jwt1, None, None, 1_020)
        .expect("verify cached");
    assert_eq!(ctx.sub.as_deref(), Some("cached-user"));
    assert_eq!(db.auth_context(), Some(ctx));

    let fetcher = MockFetcher::new(vec![Ok(jwks2)]);
    let rotated = db
        .set_auth_token_with_jwks_refresh(&jwt2, TEST_JWKS_URL, &fetcher, None, None, 1_030)
        .expect("rotate via fetcher");
    assert_eq!(rotated.sub.as_deref(), Some("rotated-user"));
    assert_eq!(db.auth_context(), Some(rotated));
    assert_eq!(fetcher.call_count(), 1);
}
