//! Optional JWT / OIDC Authentication (`AUTH_JWT_SECRET` HS256 or `AUTH_JWKS_URL` RS256/ES256).
//!
//! - When neither `AUTH_JWT_SECRET` nor `AUTH_JWKS_URL` is configured, operates in zero-config
//!   dev/gateway mode (`X-Auth-Role` > `?role=` > interactive switcher).
//! - When JWT/OIDC auth IS configured, verifies `Authorization: Bearer <jwt>` or
//!   `Cookie: <AUTH_COOKIE_NAME>=<jwt>` (default `auth_token`), extracts `sub` and `role`
//!   (or `roles[0]` / `groups[0]`), binds the Cedar principal `User::"<sub>"` in `Role::"<role>"`,
//!   and locks the session role (`role_locked = true`) so client `/set-role` requests are denied.

use crate::authz::CedarAuthorizer;
use anyhow::{Context, Result};
use axum::http::{HeaderMap, StatusCode, header};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

const JWKS_CACHE_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedPrincipal {
    pub subject: String,
    pub role: String,
    pub role_locked: bool,
    pub auth_method: &'static str,
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    #[serde(default)]
    sub: String,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    roles: Vec<String>,
    #[serde(default)]
    groups: Vec<String>,
}

enum AuthMode {
    Disabled {
        lock_header_role: bool,
    },
    Hs256 {
        decoding_key: DecodingKey,
        issuer: Option<String>,
        audience: Option<String>,
        cookie_name: String,
    },
    Jwks {
        jwks_url: String,
        http: reqwest::Client,
        cache: Arc<RwLock<Option<(Instant, JwkSet)>>>,
        issuer: Option<String>,
        audience: Option<String>,
        cookie_name: String,
    },
}

#[derive(Clone)]
pub struct JwtAuthenticator {
    mode: Arc<AuthMode>,
}

impl JwtAuthenticator {
    #[allow(dead_code)]
    pub fn disabled() -> Self {
        Self {
            mode: Arc::new(AuthMode::Disabled {
                lock_header_role: false,
            }),
        }
    }

    pub fn from_hs256(
        secret: &str,
        issuer: Option<String>,
        audience: Option<String>,
        cookie_name: Option<String>,
    ) -> Self {
        Self {
            mode: Arc::new(AuthMode::Hs256 {
                decoding_key: DecodingKey::from_secret(secret.as_bytes()),
                issuer: issuer.filter(|s| !s.trim().is_empty()),
                audience: audience.filter(|s| !s.trim().is_empty()),
                cookie_name: cookie_name
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "auth_token".to_owned()),
            }),
        }
    }

    pub fn from_env() -> Result<Self> {
        let issuer = std::env::var("AUTH_JWT_ISSUER")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let audience = std::env::var("AUTH_JWT_AUDIENCE")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let cookie_name = std::env::var("AUTH_COOKIE_NAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "auth_token".to_owned());

        if let Ok(jwks_url) = std::env::var("AUTH_JWKS_URL")
            && !jwks_url.trim().is_empty()
        {
            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .context("failed to build HTTP client for AUTH_JWKS_URL")?;
            return Ok(Self {
                mode: Arc::new(AuthMode::Jwks {
                    jwks_url: jwks_url.trim().to_owned(),
                    http,
                    cache: Arc::new(RwLock::new(None)),
                    issuer,
                    audience,
                    cookie_name,
                }),
            });
        }

        if let Ok(secret) = std::env::var("AUTH_JWT_SECRET")
            && !secret.trim().is_empty()
        {
            return Ok(Self::from_hs256(
                secret.trim(),
                issuer,
                audience,
                Some(cookie_name),
            ));
        }

        let lock_header_role = std::env::var("AUTH_LOCK_ROLE")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);
        Ok(Self {
            mode: Arc::new(AuthMode::Disabled { lock_header_role }),
        })
    }

    pub fn mode_label(&self) -> &'static str {
        match self.mode.as_ref() {
            AuthMode::Disabled { .. } => "header_or_demo",
            AuthMode::Hs256 { .. } => "jwt_hs256",
            AuthMode::Jwks { .. } => "oidc_jwks",
        }
    }

    pub fn is_jwt_enabled(&self) -> bool {
        !matches!(self.mode.as_ref(), AuthMode::Disabled { .. })
    }

    /// Resolves the authenticated principal from HTTP headers (and optional boot query string).
    /// When JWT/OIDC is enabled, fails closed with `401 Unauthorized` on missing or invalid JWTs.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
        boot_query: &str,
    ) -> std::result::Result<AuthenticatedPrincipal, StatusCode> {
        match self.mode.as_ref() {
            AuthMode::Disabled { lock_header_role } => {
                if let Some(hdr) = headers
                    .get("x-auth-role")
                    .and_then(|v| v.to_str().ok())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let role = CedarAuthorizer::normalize_role(hdr);
                    let subject = headers
                        .get("x-auth-user")
                        .and_then(|v| v.to_str().ok())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(sanitize_subject)
                        .unwrap_or_else(|| role.clone());
                    return Ok(AuthenticatedPrincipal {
                        subject,
                        role,
                        role_locked: *lock_header_role,
                        auth_method: "header",
                    });
                }

                let query_role = extract_query_role(boot_query);
                let role = CedarAuthorizer::normalize_role(&query_role);
                Ok(AuthenticatedPrincipal {
                    subject: role.clone(),
                    role,
                    role_locked: false,
                    auth_method: "demo",
                })
            }
            AuthMode::Hs256 {
                decoding_key,
                issuer,
                audience,
                cookie_name,
            } => {
                let token =
                    extract_token(headers, cookie_name).ok_or(StatusCode::UNAUTHORIZED)?;
                let header = decode_header(token).map_err(|_| StatusCode::UNAUTHORIZED)?;
                let alg = match header.alg {
                    Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512 => header.alg,
                    _ => return Err(StatusCode::UNAUTHORIZED),
                };
                let validation = build_validation(alg, issuer.as_deref(), audience.as_deref());
                let data = decode::<JwtClaims>(token, decoding_key, &validation)
                    .map_err(|_| StatusCode::UNAUTHORIZED)?;
                Ok(principal_from_claims(data.claims))
            }
            AuthMode::Jwks {
                jwks_url,
                http,
                cache,
                issuer,
                audience,
                cookie_name,
            } => {
                let token =
                    extract_token(headers, cookie_name).ok_or(StatusCode::UNAUTHORIZED)?;
                let header = decode_header(token).map_err(|_| StatusCode::UNAUTHORIZED)?;
                let alg = match header.alg {
                    Algorithm::RS256
                    | Algorithm::RS384
                    | Algorithm::RS512
                    | Algorithm::ES256
                    | Algorithm::ES384 => header.alg,
                    _ => return Err(StatusCode::UNAUTHORIZED),
                };
                let kid = header.kid.as_deref();
                let jwk = fetch_jwk(jwks_url, http, cache, kid)
                    .await
                    .ok_or(StatusCode::UNAUTHORIZED)?;
                let decoding_key =
                    DecodingKey::from_jwk(&jwk).map_err(|_| StatusCode::UNAUTHORIZED)?;
                let validation = build_validation(alg, issuer.as_deref(), audience.as_deref());
                let data = decode::<JwtClaims>(token, &decoding_key, &validation)
                    .map_err(|_| StatusCode::UNAUTHORIZED)?;
                Ok(principal_from_claims(data.claims))
            }
        }
    }
}

fn build_validation(alg: Algorithm, issuer: Option<&str>, audience: Option<&str>) -> Validation {
    let mut v = Validation::new(alg);
    v.validate_exp = true;
    if let Some(iss) = issuer {
        v.set_issuer(&[iss]);
    }
    if let Some(aud) = audience {
        v.set_audience(&[aud]);
    } else {
        v.validate_aud = false;
    }
    v
}

fn principal_from_claims(claims: JwtClaims) -> AuthenticatedPrincipal {
    let raw_role = claims
        .role
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| claims.roles.first().map(String::as_str))
        .or_else(|| claims.groups.first().map(String::as_str))
        .unwrap_or("unassigned");
    // Explicit role claim required: empty/missing role maps to "unassigned" so Cedar fails closed!
    let role = if raw_role.trim().is_empty() {
        "unassigned".to_owned()
    } else {
        CedarAuthorizer::normalize_role(raw_role)
    };
    let subject = if claims.sub.trim().is_empty() {
        role.clone()
    } else {
        sanitize_subject(&claims.sub)
    };
    AuthenticatedPrincipal {
        subject,
        role,
        role_locked: true,
        auth_method: "jwt",
    }
}

fn sanitize_subject(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '@' | '.' | '-' | '_' | ':'))
        .take(64)
        .collect();
    if cleaned.is_empty() {
        "anonymous".to_owned()
    } else {
        cleaned
    }
}

fn extract_token<'a>(headers: &'a HeaderMap, cookie_name: &str) -> Option<&'a str> {
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        && let Some(bearer) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        && !bearer.trim().is_empty()
    {
        return Some(bearer.trim());
    }
    if let Some(cookie_hdr) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        for part in cookie_hdr.split(';') {
            if let Some((k, v)) = part.trim().split_once('=')
                && k.trim() == cookie_name
                && !v.trim().is_empty()
            {
                return Some(v.trim());
            }
        }
    }
    None
}

fn extract_query_role(boot_query: &str) -> String {
    let stripped = boot_query.strip_prefix('?').unwrap_or(boot_query);
    for pair in stripped.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == "role"
            && !v.trim().is_empty()
        {
            return v.trim().to_owned();
        }
    }
    "admin".to_owned()
}

async fn fetch_jwk(
    jwks_url: &str,
    http: &reqwest::Client,
    cache: &Arc<RwLock<Option<(Instant, JwkSet)>>>,
    kid: Option<&str>,
) -> Option<jsonwebtoken::jwk::Jwk> {
    {
        let guard = cache.read().await;
        if let Some((fetched_at, set)) = guard.as_ref()
            && fetched_at.elapsed() < JWKS_CACHE_TTL
            && let Some(found) = select_jwk(set, kid)
        {
            return Some(found);
        }
    }
    // Refresh JWKS from OIDC provider
    let resp = http.get(jwks_url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let fresh: JwkSet = resp.json().await.ok()?;
    let found = select_jwk(&fresh, kid);
    let mut guard = cache.write().await;
    *guard = Some((Instant::now(), fresh));
    found
}

fn select_jwk(set: &JwkSet, kid: Option<&str>) -> Option<jsonwebtoken::jwk::Jwk> {
    if let Some(k) = kid {
        set.find(k).cloned()
    } else {
        set.keys.first().cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde::Serialize;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Serialize)]
    struct TestClaims {
        sub: String,
        role: Option<String>,
        roles: Vec<String>,
        iss: String,
        aud: String,
        exp: usize,
    }

    fn future_exp() -> usize {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as usize
            + 300
    }

    #[tokio::test]
    async fn hs256_jwt_authenticates_bearer_and_cookie_and_rejects_invalid() {
        let secret = "super-secret-jwt-key";
        let authn = JwtAuthenticator::from_hs256(
            secret,
            Some("https://idp.example.com".into()),
            Some("roc-axum-arrow".into()),
            None,
        );
        assert!(authn.is_jwt_enabled());

        let token = encode(
            &Header::new(Algorithm::HS256),
            &TestClaims {
                sub: "alice@desk.io".into(),
                role: Some("emea_desk".into()),
                roles: vec![],
                iss: "https://idp.example.com".into(),
                aud: "roc-axum-arrow".into(),
                exp: future_exp(),
            },
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();

        // 1. Bearer header succeeds and locks role
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        let p = authn.authenticate(&h, "?role=admin").await.unwrap();
        assert_eq!(p.subject, "alice@desk.io");
        assert_eq!(p.role, "emea_desk");
        assert!(p.role_locked);
        assert_eq!(p.auth_method, "jwt");

        // 2. Cookie fallback succeeds
        let mut h_cookie = HeaderMap::new();
        h_cookie.insert(
            header::COOKIE,
            format!("other=1; auth_token={token}").parse().unwrap(),
        );
        let p2 = authn.authenticate(&h_cookie, "").await.unwrap();
        assert_eq!(p2.subject, "alice@desk.io");
        assert_eq!(p2.role, "emea_desk");

        // 3. Missing token -> 401
        assert_eq!(
            authn.authenticate(&HeaderMap::new(), "?role=admin").await,
            Err(StatusCode::UNAUTHORIZED)
        );

        // 4. Wrong signature -> 401
        let bad_tok = encode(
            &Header::new(Algorithm::HS256),
            &TestClaims {
                sub: "mallory".into(),
                role: Some("admin".into()),
                roles: vec![],
                iss: "https://idp.example.com".into(),
                aud: "roc-axum-arrow".into(),
                exp: future_exp(),
            },
            &EncodingKey::from_secret(b"wrong-key"),
        )
        .unwrap();
        let mut h_bad = HeaderMap::new();
        h_bad.insert(
            header::AUTHORIZATION,
            format!("Bearer {bad_tok}").parse().unwrap(),
        );
        assert_eq!(
            authn.authenticate(&h_bad, "").await,
            Err(StatusCode::UNAUTHORIZED)
        );

        // 5. Missing role claim fails closed to "unassigned" (denied by Cedar)
        let norole_tok = encode(
            &Header::new(Algorithm::HS256),
            &TestClaims {
                sub: "guest".into(),
                role: None,
                roles: vec![],
                iss: "https://idp.example.com".into(),
                aud: "roc-axum-arrow".into(),
                exp: future_exp(),
            },
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();
        let mut h_norole = HeaderMap::new();
        h_norole.insert(
            header::AUTHORIZATION,
            format!("Bearer {norole_tok}").parse().unwrap(),
        );
        let p_nr = authn.authenticate(&h_norole, "").await.unwrap();
        assert_eq!(p_nr.role, "unassigned");
    }
}
