// SPDX-License-Identifier: Apache-2.0

//! Offline JWKS cryptographic JWT verification (`RS256` and `ES256`).

use std::collections::HashMap;

use nodedb_types::Value;
use ring::signature::{
    ECDSA_P256_SHA256_FIXED, RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents, UnparsedPublicKey,
};
use serde::Deserialize;

use crate::error::LiteError;

use super::base64url::base64url_decode;
use super::context::AuthContext;

/// Offline verifier backed by a static JWKS JSON document.
///
/// Supports `RS256` (RSA modulus >= 2048 bits) and `ES256` (P-256) signatures
/// using `ring`. Rejects `alg: none`, `HS*`, and all other algorithms.
#[derive(Debug, Clone)]
pub struct OfflineJwksVerifier {
    keys: HashMap<String, JwkKey>,
    fallback: Option<JwkKey>,
}

#[derive(Debug, Clone)]
enum JwkKey {
    Rsa {
        n: Vec<u8>,
        e: Vec<u8>,
        alg: Option<String>,
    },
    EcP256 {
        public_key: [u8; 65],
        alg: Option<String>,
    },
}

impl JwkKey {
    fn declared_alg(&self) -> Option<&str> {
        match self {
            Self::Rsa { alg, .. } | Self::EcP256 { alg, .. } => alg.as_deref(),
        }
    }
}

#[derive(Deserialize)]
struct JwksDocument {
    keys: Vec<JwkEntry>,
}

#[derive(Deserialize)]
struct JwkEntry {
    kty: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default, rename = "use")]
    key_use: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

#[derive(Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JwtAlg {
    Rs256,
    Es256,
}

impl JwtAlg {
    fn parse(raw: &str) -> Result<Self, LiteError> {
        match raw {
            "RS256" => Ok(Self::Rs256),
            "ES256" => Ok(Self::Es256),
            other => Err(auth_denied(format!("unsupported JWT algorithm '{other}'"))),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Rs256 => "RS256",
            Self::Es256 => "ES256",
        }
    }
}

impl OfflineJwksVerifier {
    /// Parse a JWKS JSON document into an offline verifier.
    ///
    /// Ignores non-signing keys (`use != "sig"`) and unsupported key types
    /// (such as `OKP`), failing if no usable `RS256` or `ES256` key remains.
    pub fn from_jwks_json(jwks_json: &str) -> Result<Self, LiteError> {
        let doc: JwksDocument =
            sonic_rs::from_str(jwks_json).map_err(|e| LiteError::BadRequest {
                detail: format!("invalid JWKS JSON: {e}"),
            })?;
        if doc.keys.is_empty() {
            return Err(LiteError::BadRequest {
                detail: "JWKS document contains no keys".into(),
            });
        }

        let mut keys = HashMap::new();
        let mut keyless = Vec::new();

        for entry in doc.keys {
            if entry.key_use.as_deref().is_some_and(|u| u != "sig") {
                continue;
            }
            let Some(key) = parse_jwk_entry(entry.kty.as_str(), &entry)? else {
                continue;
            };
            if let Some(kid) = entry.kid.filter(|k| !k.is_empty()) {
                keys.insert(kid, key);
            } else {
                keyless.push(key);
            }
        }

        let fallback = if keyless.len() == 1 && keys.is_empty() {
            keyless.pop()
        } else {
            None
        };
        if keys.is_empty() && fallback.is_none() {
            return Err(LiteError::BadRequest {
                detail: "JWKS document contains no usable RS256 or ES256 signing keys".into(),
            });
        }

        Ok(Self { keys, fallback })
    }

    /// Cryptographically verify `jwt` and extract an [`AuthContext`].
    ///
    /// Verifies `alg` (`RS256` or `ES256`), `kid` lookup, signature, required
    /// `exp` (`now_unix < exp`), optional `nbf` (`now_unix >= nbf`), and
    /// optional `expected_issuer` / `expected_audience` before returning claims.
    pub fn verify_token_to_auth_context(
        &self,
        jwt: &str,
        expected_issuer: Option<&str>,
        expected_audience: Option<&str>,
        now_unix: i64,
    ) -> Result<AuthContext, LiteError> {
        let mut parts = jwt.split('.');
        let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(auth_denied("malformed JWT: expected 3 dot-separated parts"));
        };
        if header_b64.is_empty() || payload_b64.is_empty() || sig_b64.is_empty() {
            return Err(auth_denied("malformed JWT: empty segment"));
        }

        let header_bytes = base64url_decode(header_b64)
            .map_err(|_| auth_denied("malformed JWT: invalid base64url header"))?;
        let header: JwtHeader = sonic_rs::from_slice(&header_bytes)
            .map_err(|e| auth_denied(format!("malformed JWT header JSON: {e}")))?;

        let alg = JwtAlg::parse(&header.alg)?;
        let key = self.select_key(header.kid.as_deref())?;
        if key.declared_alg().is_some_and(|a| a != alg.as_str()) {
            return Err(auth_denied(format!(
                "JWT algorithm '{}' does not match JWK alg",
                alg.as_str()
            )));
        }

        let sig = base64url_decode(sig_b64)
            .map_err(|_| auth_denied("malformed JWT: invalid base64url signature"))?;
        let signing_input = &jwt.as_bytes()[..header_b64.len() + 1 + payload_b64.len()];
        verify_signature(key, alg, signing_input, &sig)?;

        let payload_bytes = base64url_decode(payload_b64)
            .map_err(|_| auth_denied("malformed JWT: invalid base64url payload"))?;
        let mut claims: HashMap<String, Value> = sonic_rs::from_slice(&payload_bytes)
            .map_err(|e| auth_denied(format!("malformed JWT payload JSON: {e}")))?;

        validate_claims(&claims, expected_issuer, expected_audience, now_unix)?;
        Ok(extract_auth_context(&mut claims))
    }

    fn select_key(&self, kid: Option<&str>) -> Result<&JwkKey, LiteError> {
        match kid.filter(|k| !k.is_empty()) {
            Some(kid) => self
                .keys
                .get(kid)
                .ok_or_else(|| auth_denied(format!("JWT kid '{kid}' not found in JWKS"))),
            None => self
                .fallback
                .as_ref()
                .ok_or_else(|| auth_denied("JWT missing required 'kid' header")),
        }
    }
}

fn parse_jwk_entry(kty: &str, entry: &JwkEntry) -> Result<Option<JwkKey>, LiteError> {
    match kty {
        "RSA" => {
            let n_b64 = entry.n.as_deref().ok_or_else(|| LiteError::BadRequest {
                detail: "RSA JWK missing 'n'".into(),
            })?;
            let e_b64 = entry.e.as_deref().ok_or_else(|| LiteError::BadRequest {
                detail: "RSA JWK missing 'e'".into(),
            })?;
            let n = base64url_decode(n_b64).map_err(|_| LiteError::BadRequest {
                detail: "RSA JWK has invalid base64url 'n'".into(),
            })?;
            let e = base64url_decode(e_b64).map_err(|_| LiteError::BadRequest {
                detail: "RSA JWK has invalid base64url 'e'".into(),
            })?;
            if n.len() < 256 || e.is_empty() {
                return Err(LiteError::BadRequest {
                    detail: "RSA JWK modulus must be at least 2048 bits with non-empty exponent"
                        .into(),
                });
            }
            Ok(Some(JwkKey::Rsa {
                n,
                e,
                alg: entry.alg.clone(),
            }))
        }
        "EC" => {
            if entry.crv.as_deref() != Some("P-256") {
                return Ok(None);
            }
            let x_b64 = entry.x.as_deref().ok_or_else(|| LiteError::BadRequest {
                detail: "EC JWK missing 'x'".into(),
            })?;
            let y_b64 = entry.y.as_deref().ok_or_else(|| LiteError::BadRequest {
                detail: "EC JWK missing 'y'".into(),
            })?;
            let x = base64url_decode(x_b64).map_err(|_| LiteError::BadRequest {
                detail: "EC JWK has invalid base64url 'x'".into(),
            })?;
            let y = base64url_decode(y_b64).map_err(|_| LiteError::BadRequest {
                detail: "EC JWK has invalid base64url 'y'".into(),
            })?;
            if x.len() != 32 || y.len() != 32 {
                return Err(LiteError::BadRequest {
                    detail: "P-256 EC JWK coordinates must each be 32 bytes".into(),
                });
            }
            let mut public_key = [0u8; 65];
            public_key[0] = 0x04;
            public_key[1..33].copy_from_slice(&x);
            public_key[33..65].copy_from_slice(&y);
            Ok(Some(JwkKey::EcP256 {
                public_key,
                alg: entry.alg.clone(),
            }))
        }
        _ => Ok(None),
    }
}

fn verify_signature(
    key: &JwkKey,
    alg: JwtAlg,
    signing_input: &[u8],
    sig: &[u8],
) -> Result<(), LiteError> {
    match (key, alg) {
        (JwkKey::Rsa { n, e, .. }, JwtAlg::Rs256) => RsaPublicKeyComponents {
            n: n.as_slice(),
            e: e.as_slice(),
        }
        .verify(&RSA_PKCS1_2048_8192_SHA256, signing_input, sig)
        .map_err(|_| auth_denied("invalid RS256 JWT signature")),
        (JwkKey::EcP256 { public_key, .. }, JwtAlg::Es256) => {
            if sig.len() != 64 {
                return Err(auth_denied("invalid ES256 JWT signature length"));
            }
            UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, public_key.as_slice())
                .verify(signing_input, sig)
                .map_err(|_| auth_denied("invalid ES256 JWT signature"))
        }
        _ => Err(auth_denied(format!(
            "JWK key type does not match JWT algorithm '{}'",
            alg.as_str()
        ))),
    }
}

fn validate_claims(
    claims: &HashMap<String, Value>,
    expected_issuer: Option<&str>,
    expected_audience: Option<&str>,
    now_unix: i64,
) -> Result<(), LiteError> {
    let exp = claims
        .get("exp")
        .and_then(as_unix_timestamp)
        .ok_or_else(|| auth_denied("JWT missing required integer 'exp' claim"))?;
    if now_unix >= exp {
        return Err(auth_denied("JWT has expired"));
    }

    if let Some(nbf_val) = claims.get("nbf") {
        let nbf = as_unix_timestamp(nbf_val)
            .ok_or_else(|| auth_denied("JWT 'nbf' claim must be an integer timestamp"))?;
        if now_unix < nbf {
            return Err(auth_denied("JWT is not yet valid"));
        }
    }

    if let Some(expected) = expected_issuer {
        match claims.get("iss") {
            Some(Value::String(iss)) if iss == expected => {}
            _ => return Err(auth_denied("JWT issuer mismatch")),
        }
    }

    if let Some(expected) = expected_audience {
        let matched = match claims.get("aud") {
            Some(Value::String(aud)) => aud == expected,
            Some(Value::Array(items)) => items
                .iter()
                .any(|item| matches!(item, Value::String(s) if s == expected)),
            _ => false,
        };
        if !matched {
            return Err(auth_denied("JWT audience mismatch"));
        }
    }

    Ok(())
}

fn extract_auth_context(claims: &mut HashMap<String, Value>) -> AuthContext {
    let sub = take_string(claims.remove("sub"));
    let org_id = take_string(claims.remove("org_id"));
    let roles = take_string_list(claims.remove("roles"));

    let mut permissions = take_string_list(claims.remove("permissions"));
    for key in ["scopes", "scope"] {
        for item in take_string_list(claims.remove(key)) {
            if !permissions.contains(&item) {
                permissions.push(item);
            }
        }
    }

    let act = match claims.remove("act") {
        Some(Value::Object(mut map)) => take_string(map.remove("sub")),
        Some(Value::String(s)) => Some(s),
        _ => None,
    };
    let impersonated_by = take_string(claims.remove("impersonated_by"));

    for reserved in ["exp", "nbf", "iat", "iss", "aud", "jti"] {
        claims.remove(reserved);
    }

    let mut custom = std::mem::take(claims);
    if let Some(Value::Object(nested)) = custom.remove("custom") {
        for (k, v) in nested {
            custom.entry(k).or_insert(v);
        }
    }

    AuthContext {
        sub,
        org_id,
        roles,
        permissions,
        act,
        impersonated_by,
        custom,
    }
}

fn as_unix_timestamp(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(i) => Some(*i),
        _ => None,
    }
}

fn take_string(value: Option<Value>) -> Option<String> {
    match value {
        Some(Value::String(s)) => Some(s),
        _ => None,
    }
}

fn take_string_list(value: Option<Value>) -> Vec<String> {
    match value {
        Some(Value::Array(items)) => items
            .into_iter()
            .filter_map(|item| match item {
                Value::String(s) => Some(s),
                _ => None,
            })
            .collect(),
        Some(Value::String(s)) => s
            .split_whitespace()
            .filter(|part| !part.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

fn auth_denied(reason: impl Into<String>) -> LiteError {
    LiteError::AuthorizationDenied {
        resource: reason.into(),
    }
}
