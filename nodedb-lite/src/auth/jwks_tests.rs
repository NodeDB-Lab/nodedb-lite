// SPDX-License-Identifier: Apache-2.0

//! Unit tests for offline JWKS cryptographic JWT verification.

use nodedb_types::Value;
use ring::rand::SystemRandom;
use ring::signature::{
    ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair, RSA_PKCS1_SHA256, RsaKeyPair,
};

use crate::error::LiteError;
use crate::{NodeDbLite, PagedbStorageMem};

use super::base64url::{base64url_decode, base64url_encode};
use super::jwks::OfflineJwksVerifier;

// Test-only ephemeral RSA-2048 PKCS#8 DER keypair generated for unit tests.
const TEST_RSA_PKCS8_B64U: &str = concat!(
    "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCPnrlT3LeEC2dmiR7mBSIpHAGv",
    "GzFanw0RxkXEBwJe21ojx7HyigToSMZbtmHyyn7hDP2f4q6dbAuAtf0PumO6cZiUWK0iL-nVOOCE",
    "YX3dQ8XSTL6DCcEwm9vAdvGV10xQmA1wYtxeT5uxSaQdyJV4UiFE2HmLS1K141bW6fcg6hoVCdQa",
    "JDKhhnhREPYg1zkeDPebczA7naDCUk_fw3aAtNYSZUooUPIYIADFIwJqwhp_iSKuhNyWvpcpdHNj",
    "fNjG7G3dEfD5pKDftG3YynqV9FxYtCR4Q7bphJK2-PDxVALQcVCvddTsGDGksJz1FfSG6mEKzt8F",
    "9qCj0r6U4xCxAgMBAAECggEAC8NYkw-UIVbMxodrFjRr7pmKYsTzpyQ5ThAjBTH8xfep253ey4p1",
    "6e-R_Y-D2L6woy6s9EQ9AIxJqeZd_oSJ6AqnUFkt_wuVF59ztiwFAtMq9_VMsk9heSF-33XuhhMO",
    "_1fg2-hg-8GB80SgkkbsRSFW87xWQiwub1LaOTqLAPFEMVPI_3oB8VSfSU3zkiHPQNgc2pTovB6B",
    "x0w8P37i6-H1NYdiB7KEayddp_10sUwRo1TnmD212E935cGFz79H-FBeoF803rWHijuDWRnetS0-",
    "JxVFtlJLSuXy_NQUZq1QGL0M3DzIqfyKbbpC5aCGahEOWro6GVG9g0to3_PG8QKBgQDK36_lxl4h",
    "d3iQ1pS40CdPWsRk0JXp_nSqUsQrjJdX_MRTUViUKMKqZ5e3DaH-m4eM7aVrmhHn7Y1WSOlaQkH_",
    "9hH5v9a1SNA9bNQfVGJUEE1rPsBxZ_0oE_lPC1rSfKkjV3eWfesNqXRuE0UzAFslKQgykDnBm5F-",
    "e55HtPBceQKBgQC1OsPyfOJXKQy334ioSO5S6rgs--1X7m60mx8WnUF9QU6pq-31Y6vkMgbujE0n",
    "HQ_ZAwZ_jBglRS3DEPRsWhALctLlroWV88tZ0Hg9CFZGZvDQM7ikdA80pqCNbNPefPrEqsVne0Fo",
    "lxrU5z6f_BP7CVm2yBoySmnEf_BBogxX-QKBgQCQtUvHj153aruiPJ1q0ncnwGvUKYC1nt5i25S4",
    "J5mQlmkHsT-ItyZb3Ha4iM3jSdc_bAgRn51kHOsy_-ELk7V2OXSK_A7P0rdPCUCpdEyK__HpLKKi",
    "gfVu0AiGHGhVObx_zBUuUHUIkrXNCovSnE9nS0RgpMW91xTJ7q1xIpxMqQKBgA2kJ72n4s2WvGtW",
    "uw2Xt8CsBEL2j43v14tmpbdpDNXlxYsF8vpmjzi0_0qTavdHu7qk_Kc7H1Im2-Pz8cH6IX0LHo7F",
    "TS7VU_gltfc6GmxgMT4qtnpCdiaLaEhc6bG0jJejFwrL_0dlIFLoORGHwuVBdexJMZeZfE6bJrV6",
    "Ah3ZAoGAH4X43A23h85oP6cpgEEwBbAQ8MsMH7JrMxiuUUeW1x0hqEaKjNH6jSPrWCksp20TOOaf",
    "13seKPzjYg-5_V7lrp8NpUu-85lZFx6DMS0TddncPzC-DYFsHiFObQeV74g_240XI6L79lKAFS0j",
    "NWehS-sTEttnBLIpnUR7cBSqhGI",
);
const TEST_RSA_N_B64U: &str = concat!(
    "j565U9y3hAtnZoke5gUiKRwBrxsxWp8NEcZFxAcCXttaI8ex8ooE6EjGW7Zh8sp-4Qz9n-KunWwL",
    "gLX9D7pjunGYlFitIi_p1TjghGF93UPF0ky-gwnBMJvbwHbxlddMUJgNcGLcXk-bsUmkHciVeFIh",
    "RNh5i0tSteNW1un3IOoaFQnUGiQyoYZ4URD2INc5Hgz3m3MwO52gwlJP38N2gLTWEmVKKFDyGCAA",
    "xSMCasIaf4kiroTclr6XKXRzY3zYxuxt3RHw-aSg37Rt2Mp6lfRcWLQkeEO26YSStvjw8VQC0HFQ",
    "r3XU7BgxpLCc9RX0huphCs7fBfago9K-lOMQsQ",
);
const TEST_RSA_E_B64U: &str = "AQAB";

fn generate_es256_pair() -> (EcdsaKeyPair, String) {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
        .expect("generate ES256 keypair");
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
        .expect("load ES256 keypair");
    let pub_bytes = pair.public_key().as_ref();
    assert_eq!(pub_bytes.len(), 65);
    assert_eq!(pub_bytes[0], 0x04);
    let x = base64url_encode(&pub_bytes[1..33]);
    let y = base64url_encode(&pub_bytes[33..65]);
    let jwks = format!(
        r#"{{"keys":[{{"kty":"EC","crv":"P-256","kid":"es-1","use":"sig","alg":"ES256","x":"{x}","y":"{y}"}}]}}"#
    );
    (pair, jwks)
}

fn sign_es256(pair: &EcdsaKeyPair, header_json: &str, payload_json: &str) -> String {
    let rng = SystemRandom::new();
    let h = base64url_encode(header_json.as_bytes());
    let p = base64url_encode(payload_json.as_bytes());
    let input = format!("{h}.{p}");
    let sig = pair.sign(&rng, input.as_bytes()).expect("sign ES256");
    format!("{input}.{}", base64url_encode(sig.as_ref()))
}

fn load_rs256_pair() -> (RsaKeyPair, String) {
    let der = base64url_decode(TEST_RSA_PKCS8_B64U).expect("decode test rsa pkcs8");
    let pair = RsaKeyPair::from_pkcs8(&der).expect("load test rsa keypair");
    let jwks = format!(
        r#"{{"keys":[{{"kty":"RSA","kid":"rs-1","use":"sig","alg":"RS256","n":"{TEST_RSA_N_B64U}","e":"{TEST_RSA_E_B64U}"}}]}}"#
    );
    (pair, jwks)
}

fn sign_rs256(pair: &RsaKeyPair, header_json: &str, payload_json: &str) -> String {
    let rng = SystemRandom::new();
    let h = base64url_encode(header_json.as_bytes());
    let p = base64url_encode(payload_json.as_bytes());
    let input = format!("{h}.{p}");
    let mut sig = vec![0u8; pair.public().modulus_len()];
    pair.sign(&RSA_PKCS1_SHA256, &rng, input.as_bytes(), &mut sig)
        .expect("sign RS256");
    format!("{input}.{}", base64url_encode(&sig))
}

#[test]
fn es256_verifies_valid_token_and_extracts_claims() {
    let (pair, jwks) = generate_es256_pair();
    let verifier = OfflineJwksVerifier::from_jwks_json(&jwks).expect("verifier");
    let header = r#"{"alg":"ES256","typ":"JWT","kid":"es-1"}"#;
    let payload = r#"{
        "iss":"https://auth.nodedb.dev",
        "aud":["nodedb-lite","mobile"],
        "sub":"user-42",
        "org_id":"org-7",
        "roles":["admin","editor"],
        "permissions":["docs:read"],
        "scopes":"docs:write docs:read",
        "act":{"sub":"agent-bot-1"},
        "impersonated_by":"ops-admin",
        "region":"ap-southeast",
        "custom":{"tier":"pro"},
        "nbf":1700000000,
        "exp":1700003600
    }"#;
    let jwt = sign_es256(&pair, header, payload);
    let ctx = verifier
        .verify_token_to_auth_context(
            &jwt,
            Some("https://auth.nodedb.dev"),
            Some("nodedb-lite"),
            1700000100,
        )
        .expect("valid ES256 token");

    assert_eq!(ctx.sub.as_deref(), Some("user-42"));
    assert_eq!(
        ctx.resolve_auth_ref("id"),
        Some(Value::String("user-42".into()))
    );
    assert_eq!(ctx.org_id.as_deref(), Some("org-7"));
    assert_eq!(ctx.roles, vec!["admin", "editor"]);
    assert_eq!(ctx.permissions, vec!["docs:read", "docs:write"]);
    assert_eq!(ctx.act.as_deref(), Some("agent-bot-1"));
    assert_eq!(ctx.impersonated_by.as_deref(), Some("ops-admin"));
    assert_eq!(
        ctx.jwt_claim("custom.region"),
        Some(Value::String("ap-southeast".into()))
    );
    assert_eq!(ctx.jwt_claim("tier"), Some(Value::String("pro".into())));
}

#[test]
fn es256_rejects_tampered_expired_wrong_kid_and_disallowed_algs() {
    let (pair, jwks) = generate_es256_pair();
    let verifier = OfflineJwksVerifier::from_jwks_json(&jwks).expect("verifier");
    let header = r#"{"alg":"ES256","typ":"JWT","kid":"es-1"}"#;
    let payload = r#"{"sub":"u1","iss":"https://issuer","aud":"app","nbf":100,"exp":200}"#;
    let jwt = sign_es256(&pair, header, payload);

    // Tampered signature.
    let mut parts: Vec<String> = jwt.split('.').map(str::to_owned).collect();
    let mut sig = base64url_decode(&parts[2]).expect("decode sig");
    sig[0] ^= 0xff;
    parts[2] = base64url_encode(&sig);
    let tampered = parts.join(".");
    assert!(matches!(
        verifier.verify_token_to_auth_context(&tampered, None, None, 150),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Expired token (`now_unix >= exp`).
    assert!(matches!(
        verifier.verify_token_to_auth_context(&jwt, None, None, 200),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Not yet valid (`now_unix < nbf`).
    assert!(matches!(
        verifier.verify_token_to_auth_context(&jwt, None, None, 99),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Wrong issuer / audience.
    assert!(matches!(
        verifier.verify_token_to_auth_context(&jwt, Some("https://other"), None, 150),
        Err(LiteError::AuthorizationDenied { .. })
    ));
    assert!(matches!(
        verifier.verify_token_to_auth_context(&jwt, None, Some("other-app"), 150),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Wrong kid.
    let wrong_kid = sign_es256(&pair, r#"{"alg":"ES256","kid":"missing"}"#, payload);
    assert!(matches!(
        verifier.verify_token_to_auth_context(&wrong_kid, None, None, 150),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Missing required exp.
    let no_exp = sign_es256(&pair, header, r#"{"sub":"u1"}"#);
    assert!(matches!(
        verifier.verify_token_to_auth_context(&no_exp, None, None, 150),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    // Disallowed algorithms: none and HS256.
    for alg in ["none", "HS256"] {
        let h = base64url_encode(format!(r#"{{"alg":"{alg}","kid":"es-1"}}"#).as_bytes());
        let p = base64url_encode(payload.as_bytes());
        let forged = format!("{h}.{p}.AAAA");
        assert!(matches!(
            verifier.verify_token_to_auth_context(&forged, None, None, 150),
            Err(LiteError::AuthorizationDenied { .. })
        ));
    }
}

#[test]
fn rs256_verifies_valid_token_and_rejects_tampered_or_wrong_kid() {
    let (pair, jwks) = load_rs256_pair();
    let verifier = OfflineJwksVerifier::from_jwks_json(&jwks).expect("verifier");
    let header = r#"{"alg":"RS256","typ":"JWT","kid":"rs-1"}"#;
    let payload = r#"{"sub":"rsa-user","org_id":"org-r","act":{"sub":"svc"},"impersonated_by":"boss","exp":999}"#;
    let jwt = sign_rs256(&pair, header, payload);

    let ctx = verifier
        .verify_token_to_auth_context(&jwt, None, None, 500)
        .expect("valid RS256 token");
    assert_eq!(ctx.sub.as_deref(), Some("rsa-user"));
    assert_eq!(ctx.org_id.as_deref(), Some("org-r"));
    assert_eq!(ctx.act.as_deref(), Some("svc"));
    assert_eq!(ctx.impersonated_by.as_deref(), Some("boss"));

    let mut parts: Vec<String> = jwt.split('.').map(str::to_owned).collect();
    let mut sig = base64url_decode(&parts[2]).expect("decode sig");
    if let Some(last) = sig.last_mut() {
        *last ^= 0x01;
    }
    parts[2] = base64url_encode(&sig);
    assert!(matches!(
        verifier.verify_token_to_auth_context(&parts.join("."), None, None, 500),
        Err(LiteError::AuthorizationDenied { .. })
    ));

    let wrong_kid = sign_rs256(&pair, r#"{"alg":"RS256","kid":"wrong"}"#, payload);
    assert!(matches!(
        verifier.verify_token_to_auth_context(&wrong_kid, None, None, 500),
        Err(LiteError::AuthorizationDenied { .. })
    ));
}

#[tokio::test]
async fn node_db_lite_set_auth_token_with_jwks_installs_context() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    let (pair, jwks) = generate_es256_pair();
    let jwt = sign_es256(
        &pair,
        r#"{"alg":"ES256","kid":"es-1"}"#,
        r#"{"sub":"u-jwks","org_id":"org-j","exp":500}"#,
    );

    let ctx = db
        .set_auth_token_with_jwks(&jwt, &jwks, None, None, 100)
        .expect("install verified token");
    assert_eq!(ctx.sub.as_deref(), Some("u-jwks"));
    assert_eq!(db.auth_context(), Some(ctx));
}
