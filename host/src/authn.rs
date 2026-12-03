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
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::RwLock;

type HmacSha256 = Hmac<Sha256>;
static OIDC_NONCE_SEQ: AtomicU64 = AtomicU64::new(1);
const OIDC_TX_COOKIE_NAME: &str = "oidc_tx";
const OIDC_TX_TTL_SECS: u64 = 300;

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
        jwks_url: Option<String>,
        oidc_issuer: Option<String>,
        discovered_jwks: Arc<RwLock<Option<(Instant, String)>>>,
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
                    jwks_url: Some(jwks_url.trim().to_owned()),
                    oidc_issuer: None,
                    discovered_jwks: Arc::new(RwLock::new(None)),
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

        // Zero-boilerplate OIDC JWKS auto-discovery: if OIDC_ISSUER_URL is set without an
        // explicit AUTH_JWKS_URL or AUTH_JWT_SECRET, discover `jwks_uri` automatically!
        if let Ok(oidc_issuer) = std::env::var("OIDC_ISSUER_URL")
            && !oidc_issuer.trim().is_empty()
        {
            let norm_issuer = oidc_issuer.trim().trim_end_matches('/').to_owned();
            let eff_audience = audience.or_else(|| {
                std::env::var("OIDC_CLIENT_ID")
                    .ok()
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
            });
            return Self::from_oidc_discovery(
                norm_issuer.clone(),
                issuer.or(Some(norm_issuer)),
                eff_audience,
                Some(cookie_name),
            );
        }

        let lock_header_role = std::env::var("AUTH_LOCK_ROLE")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);
        Ok(Self {
            mode: Arc::new(AuthMode::Disabled { lock_header_role }),
        })
    }

    /// Creates a JWKS authenticator that discovers `jwks_uri` lazily from
    /// `{oidc_issuer}/.well-known/openid-configuration`.
    pub fn from_oidc_discovery(
        oidc_issuer: String,
        issuer: Option<String>,
        audience: Option<String>,
        cookie_name: Option<String>,
    ) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .context("failed to build HTTP client for OIDC JWKS discovery")?;
        Ok(Self {
            mode: Arc::new(AuthMode::Jwks {
                jwks_url: None,
                oidc_issuer: Some(oidc_issuer.trim().trim_end_matches('/').to_owned()),
                discovered_jwks: Arc::new(RwLock::new(None)),
                http,
                cache: Arc::new(RwLock::new(None)),
                issuer: issuer.filter(|s| !s.trim().is_empty()),
                audience: audience.filter(|s| !s.trim().is_empty()),
                cookie_name: cookie_name
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "auth_token".to_owned()),
            }),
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

    pub fn cookie_name(&self) -> &str {
        match self.mode.as_ref() {
            AuthMode::Disabled { .. } => "auth_token",
            AuthMode::Hs256 { cookie_name, .. } | AuthMode::Jwks { cookie_name, .. } => {
                cookie_name.as_str()
            }
        }
    }

    /// Validates a raw JWT string against the configured HS256 or JWKS verifier and returns
    /// the verified Cedar `AuthenticatedPrincipal` (used both for HTTP requests and OIDC callbacks).
    pub async fn verify_token(
        &self,
        token: &str,
    ) -> std::result::Result<AuthenticatedPrincipal, StatusCode> {
        match self.mode.as_ref() {
            AuthMode::Disabled { .. } => Err(StatusCode::UNAUTHORIZED),
            AuthMode::Hs256 {
                decoding_key,
                issuer,
                audience,
                ..
            } => {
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
                oidc_issuer,
                discovered_jwks,
                http,
                cache,
                issuer,
                audience,
                ..
            } => {
                let header = decode_header(token).map_err(|_| StatusCode::UNAUTHORIZED)?;
                let alg = match header.alg {
                    Algorithm::RS256
                    | Algorithm::RS384
                    | Algorithm::RS512
                    | Algorithm::ES256
                    | Algorithm::ES384 => header.alg,
                    _ => return Err(StatusCode::UNAUTHORIZED),
                };
                let resolved_jwks = resolve_jwks_url(
                    jwks_url.as_deref(),
                    oidc_issuer.as_deref(),
                    http,
                    discovered_jwks,
                )
                .await
                .ok_or(StatusCode::UNAUTHORIZED)?;
                let kid = header.kid.as_deref();
                let jwk = fetch_jwk(&resolved_jwks, http, cache, kid)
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
            AuthMode::Hs256 { cookie_name, .. } | AuthMode::Jwks { cookie_name, .. } => {
                let token =
                    extract_token(headers, cookie_name).ok_or(StatusCode::UNAUTHORIZED)?;
                self.verify_token(token).await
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

async fn resolve_jwks_url(
    explicit_jwks: Option<&str>,
    oidc_issuer: Option<&str>,
    http: &reqwest::Client,
    discovered: &Arc<RwLock<Option<(Instant, String)>>>,
) -> Option<String> {
    if let Some(url) = explicit_jwks {
        return Some(url.to_owned());
    }
    let issuer = oidc_issuer?;
    {
        let guard = discovered.read().await;
        if let Some((fetched_at, url)) = guard.as_ref()
            && fetched_at.elapsed() < JWKS_CACHE_TTL
        {
            return Some(url.clone());
        }
    }
    let well_known = format!("{}/.well-known/openid-configuration", issuer.trim_end_matches('/'));
    let resp = http.get(&well_known).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let doc: OidcEndpoints = resp.json().await.ok()?;
    let jwks = doc.jwks_uri.filter(|s| !s.trim().is_empty())?;
    let mut guard = discovered.write().await;
    *guard = Some((Instant::now(), jwks.clone()));
    Some(jwks)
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

/// Discovered (or explicitly overridden) OIDC provider endpoints.
#[derive(Debug, Clone, Deserialize)]
pub struct OidcEndpoints {
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default)]
    pub jwks_uri: Option<String>,
    #[serde(default)]
    pub end_session_endpoint: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OidcTxPayload {
    state: String,
    code_verifier: String,
    return_to: String,
    exp_unix: u64,
}

#[derive(Debug, Deserialize)]
struct TokenEndpointResponse {
    #[serde(default)]
    id_token: Option<String>,
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct OidcConfig {
    pub issuer_url: String,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub redirect_uri: String,
    pub scopes: String,
    pub cookie_name: String,
    pub secure_cookies: bool,
    pub authorize_override: Option<String>,
    pub token_override: Option<String>,
    pub logout_override: Option<String>,
}

/// Optional OIDC / OAuth2 Authorization Code + PKCE (`S256`) login client.
/// Uses an HMAC-signed `HttpOnly; SameSite=Lax` transaction cookie (`oidc_tx`, 300s TTL)
/// so zero server-side state tables are required across horizontal replicas.
#[derive(Clone)]
pub struct OidcClient {
    cfg: Arc<OidcConfig>,
    signing_secret: Arc<Vec<u8>>,
    http: reqwest::Client,
    discovery_cache: Arc<RwLock<Option<(Instant, OidcEndpoints)>>>,
}

impl OidcClient {
    pub fn new(cfg: OidcConfig, signing_secret: Arc<Vec<u8>>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .context("failed to build HTTP client for OIDC")?;
        Ok(Self {
            cfg: Arc::new(cfg),
            signing_secret,
            http,
            discovery_cache: Arc::new(RwLock::new(None)),
        })
    }

    pub fn from_env(signing_secret: Arc<Vec<u8>>, secure_cookies: bool) -> Result<Option<Self>> {
        let issuer = std::env::var("OIDC_ISSUER_URL")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty());
        let client_id = std::env::var("OIDC_CLIENT_ID")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let redirect_uri = std::env::var("OIDC_REDIRECT_URI")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let (Some(issuer_url), Some(client_id), Some(redirect_uri)) =
            (issuer, client_id, redirect_uri)
        else {
            return Ok(None);
        };

        let client_secret = std::env::var("OIDC_CLIENT_SECRET")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let scopes = std::env::var("OIDC_SCOPES")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "openid profile email".to_owned());
        let cookie_name = std::env::var("AUTH_COOKIE_NAME")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "auth_token".to_owned());
        let authorize_override = std::env::var("OIDC_AUTHORIZE_URL")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let token_override = std::env::var("OIDC_TOKEN_URL")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let logout_override = std::env::var("OIDC_LOGOUT_URL")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        Ok(Some(Self::new(
            OidcConfig {
                issuer_url,
                client_id,
                client_secret,
                redirect_uri,
                scopes,
                cookie_name,
                secure_cookies,
                authorize_override,
                token_override,
                logout_override,
            },
            signing_secret,
        )?))
    }

    /// Resolves OIDC endpoints via cached `/.well-known/openid-configuration` discovery
    /// (respecting any explicit env overrides).
    pub async fn discover(&self) -> Result<OidcEndpoints> {
        if let (Some(auth_ep), Some(tok_ep)) = (
            self.cfg.authorize_override.as_ref(),
            self.cfg.token_override.as_ref(),
        ) {
            return Ok(OidcEndpoints {
                authorization_endpoint: auth_ep.clone(),
                token_endpoint: tok_ep.clone(),
                jwks_uri: None,
                end_session_endpoint: self.cfg.logout_override.clone(),
            });
        }

        {
            let guard = self.discovery_cache.read().await;
            if let Some((fetched_at, eps)) = guard.as_ref()
                && fetched_at.elapsed() < JWKS_CACHE_TTL
            {
                return Ok(eps.clone());
            }
        }

        let well_known = format!(
            "{}/.well-known/openid-configuration",
            self.cfg.issuer_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .get(&well_known)
            .send()
            .await
            .with_context(|| format!("OIDC discovery GET {well_known} failed"))?;
        if !resp.status().is_success() {
            anyhow::bail!("OIDC discovery returned HTTP {}", resp.status());
        }
        let mut eps: OidcEndpoints = resp
            .json()
            .await
            .context("invalid OIDC discovery JSON")?;
        if let Some(a) = &self.cfg.authorize_override {
            eps.authorization_endpoint = a.clone();
        }
        if let Some(t) = &self.cfg.token_override {
            eps.token_endpoint = t.clone();
        }
        if let Some(l) = &self.cfg.logout_override {
            eps.end_session_endpoint = Some(l.clone());
        }

        let mut guard = self.discovery_cache.write().await;
        *guard = Some((Instant::now(), eps.clone()));
        Ok(eps)
    }

    /// Starts an OIDC Authorization Code + PKCE (`S256`) login flow.
    /// Returns `(authorize_redirect_url, set_cookie_header_for_oidc_tx)`.
    pub async fn start_login(&self, return_to_raw: Option<&str>) -> Result<(String, String)> {
        let eps = self.discover().await?;
        let state = generate_random_b64url(&self.signing_secret, 24);
        let code_verifier = generate_random_b64url(&self.signing_secret, 32);
        let code_challenge = pkce_s256_challenge(&code_verifier);
        let return_to = sanitize_return_to(return_to_raw.unwrap_or("/"));

        let exp_unix = now_unix_secs() + OIDC_TX_TTL_SECS;
        let tx = OidcTxPayload {
            state: state.clone(),
            code_verifier,
            return_to,
            exp_unix,
        };
        let signed_tx = sign_oidc_tx(&self.signing_secret, &tx)?;
        let tx_cookie = format_cookie(
            OIDC_TX_COOKIE_NAME,
            &signed_tx,
            OIDC_TX_TTL_SECS,
            self.cfg.secure_cookies,
        );

        let sep = if eps.authorization_endpoint.contains('?') {
            "&"
        } else {
            "?"
        };
        let auth_url = format!(
            "{}{sep}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&code_challenge={}&code_challenge_method=S256",
            eps.authorization_endpoint,
            percent_encode_component(&self.cfg.client_id),
            percent_encode_component(&self.cfg.redirect_uri),
            percent_encode_component(&self.cfg.scopes),
            percent_encode_component(&state),
            percent_encode_component(&code_challenge),
        );
        Ok((auth_url, tx_cookie))
    }

    /// Completes the OIDC `/auth/callback?code=...&state=...` exchange:
    /// verifies the signed `oidc_tx` cookie and CSRF `state`, exchanges `code` + PKCE
    /// `code_verifier` at the IdP's `token_endpoint`, verifies the returned JWT via `authn`,
    /// and returns `(return_to_path, set_auth_cookie, clear_tx_cookie, principal)`.
    pub async fn finish_callback(
        &self,
        headers: &HeaderMap,
        code: &str,
        state: &str,
        authn: &JwtAuthenticator,
    ) -> std::result::Result<(String, String, String, AuthenticatedPrincipal), StatusCode> {
        if code.trim().is_empty() || state.trim().is_empty() {
            return Err(StatusCode::BAD_REQUEST);
        }
        let raw_tx = extract_cookie(headers, OIDC_TX_COOKIE_NAME).ok_or(StatusCode::UNAUTHORIZED)?;
        let tx = verify_oidc_tx(&self.signing_secret, raw_tx).ok_or(StatusCode::UNAUTHORIZED)?;
        if !constant_time_eq(tx.state.as_bytes(), state.as_bytes()) {
            return Err(StatusCode::UNAUTHORIZED);
        }

        let eps = self.discover().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
        let mut form_pairs: Vec<(&str, &str)> = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", &self.cfg.redirect_uri),
            ("client_id", &self.cfg.client_id),
            ("code_verifier", &tx.code_verifier),
        ];
        if let Some(secret) = self.cfg.client_secret.as_deref() {
            form_pairs.push(("client_secret", secret));
        }
        let form_body = encode_form_urlencoded(&form_pairs);

        let resp = self
            .http
            .post(&eps.token_endpoint)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::ACCEPT, "application/json")
            .body(form_body)
            .send()
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        if !resp.status().is_success() {
            return Err(StatusCode::UNAUTHORIZED);
        }
        let tok_res: TokenEndpointResponse =
            resp.json().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
        let raw_jwt = tok_res
            .id_token
            .or(tok_res.access_token)
            .filter(|s| !s.trim().is_empty())
            .ok_or(StatusCode::UNAUTHORIZED)?;

        let principal = authn.verify_token(&raw_jwt).await?;
        let max_age = tok_res.expires_in.unwrap_or(3600).clamp(60, 86_400);
        let auth_cookie = format_cookie(
            &self.cfg.cookie_name,
            &raw_jwt,
            max_age,
            self.cfg.secure_cookies,
        );
        let clear_tx = clear_cookie(OIDC_TX_COOKIE_NAME, self.cfg.secure_cookies);
        Ok((tx.return_to, auth_cookie, clear_tx, principal))
    }

    /// Clears both `auth_token` and `oidc_tx` cookies and resolves the logout redirect target
    /// (`end_session_endpoint` when advertised by the IdP, else `/`).
    pub async fn logout_redirect(&self) -> (String, String, String) {
        let clear_auth = clear_cookie(&self.cfg.cookie_name, self.cfg.secure_cookies);
        let clear_tx = clear_cookie(OIDC_TX_COOKIE_NAME, self.cfg.secure_cookies);
        let target = self
            .discover()
            .await
            .ok()
            .and_then(|e| e.end_session_endpoint)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "/".to_owned());
        (target, clear_auth, clear_tx)
    }
}

pub fn clear_auth_cookie_header(cookie_name: &str, secure: bool) -> String {
    clear_cookie(cookie_name, secure)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn generate_random_b64url(secret: &[u8], byte_len: usize) -> String {
    let mut buf = vec![0u8; byte_len];
    let mut filled = false;
    #[cfg(unix)]
    {
        use std::io::Read;
        if let Ok(mut f) = std::fs::File::open("/dev/urandom")
            && f.read_exact(&mut buf).is_ok()
        {
            filled = true;
        }
    }
    if !filled {
        let seq = OIDC_NONCE_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC key valid");
        mac.update(&seq.to_le_bytes());
        mac.update(&nanos.to_le_bytes());
        mac.update(&std::process::id().to_le_bytes());
        let digest = mac.finalize().into_bytes();
        for (i, b) in buf.iter_mut().enumerate() {
            *b = digest[i % digest.len()];
        }
    }
    URL_SAFE_NO_PAD.encode(&buf)
}

pub(crate) fn pkce_s256_challenge(verifier: &str) -> String {
    let digest = Sha256::digest(verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(digest)
}

fn sign_oidc_tx(secret: &[u8], tx: &OidcTxPayload) -> Result<String> {
    let json = serde_json::to_vec(tx)?;
    let payload = URL_SAFE_NO_PAD.encode(json);
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC key valid");
    mac.update(payload.as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok(format!("{payload}.{sig}"))
}

fn verify_oidc_tx(secret: &[u8], raw: &str) -> Option<OidcTxPayload> {
    let (payload_b64, sig_b64) = raw.split_once('.')?;
    let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64).ok()?;
    let mut mac = HmacSha256::new_from_slice(secret).ok()?;
    mac.update(payload_b64.as_bytes());
    mac.verify_slice(&sig_bytes).ok()?;
    let json_bytes = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
    let tx: OidcTxPayload = serde_json::from_slice(&json_bytes).ok()?;
    if tx.exp_unix < now_unix_secs() {
        return None;
    }
    Some(tx)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn extract_cookie<'a>(headers: &'a HeaderMap, cookie_name: &str) -> Option<&'a str> {
    let cookie_hdr = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in cookie_hdr.split(';') {
        if let Some((k, v)) = part.trim().split_once('=')
            && k.trim() == cookie_name
            && !v.trim().is_empty()
        {
            return Some(v.trim());
        }
    }
    None
}

fn format_cookie(name: &str, value: &str, max_age: u64, secure: bool) -> String {
    if secure {
        format!("{name}={value}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age}; Secure")
    } else {
        format!("{name}={value}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age}")
    }
}

fn clear_cookie(name: &str, secure: bool) -> String {
    format_cookie(name, "", 0, secure)
}

fn sanitize_return_to(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('/') && !trimmed.starts_with("//") && !trimmed.contains(['\r', '\n']) {
        trimmed.to_owned()
    } else {
        "/".to_owned()
    }
}

pub(crate) fn percent_encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn encode_form_urlencoded(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", percent_encode_component(k), percent_encode_component(v)))
        .collect::<Vec<_>>()
        .join("&")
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

    #[tokio::test]
    async fn oidc_pkce_discovery_login_callback_and_logout_flow() {
        use axum::{Json, Router, routing::{get, post}};
        use std::sync::Mutex as StdMutex;

        let jwt_secret = "mock-oidc-hs256-secret";
        let expected_challenge: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));
        let challenge_for_tok = expected_challenge.clone();

        // Bind ephemeral mock OIDC IdP on 127.0.0.1:0
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let base_for_disc = base_url.clone();
        let base_for_tok = base_url.clone();

        let idp_app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(move || {
                    let b = base_for_disc.clone();
                    async move {
                        Json(serde_json::json!({
                            "issuer": b,
                            "authorization_endpoint": format!("{b}/authorize"),
                            "token_endpoint": format!("{b}/token"),
                            "end_session_endpoint": format!("{b}/endsession"),
                        }))
                    }
                }),
            )
            .route(
                "/token",
                post(move |body: String| {
                    let b = base_for_tok.clone();
                    let ch_lock = challenge_for_tok.clone();
                    async move {
                        let mut form = std::collections::HashMap::<String, String>::new();
                        for part in body.split('&') {
                            if let Some((k, v)) = part.split_once('=') {
                                form.insert(k.to_owned(), v.to_owned());
                            }
                        }
                        assert_eq!(form.get("grant_type").map(String::as_str), Some("authorization_code"));
                        assert_eq!(form.get("code").map(String::as_str), Some("auth-code-123"));
                        let verifier = form.get("code_verifier").expect("PKCE code_verifier required");
                        let expected = ch_lock.lock().unwrap().clone().unwrap();
                        assert_eq!(pkce_s256_challenge(verifier), expected, "PKCE S256 verifier mismatch");

                        let id_token = encode(
                            &Header::new(Algorithm::HS256),
                            &TestClaims {
                                sub: "alice@oidc.io".into(),
                                role: Some("emea_desk".into()),
                                roles: vec![],
                                iss: b,
                                aud: "roc-client".into(),
                                exp: future_exp(),
                            },
                            &EncodingKey::from_secret(jwt_secret.as_bytes()),
                        )
                        .unwrap();
                        Json(serde_json::json!({
                            "id_token": id_token,
                            "token_type": "Bearer",
                            "expires_in": 600
                        }))
                    }
                }),
            );

        let idp_task = tokio::spawn(async move {
            let _ = axum::serve(listener, idp_app).await;
        });

        let authn = JwtAuthenticator::from_hs256(
            jwt_secret,
            Some(base_url.clone()),
            Some("roc-client".into()),
            None,
        );
        let oidc = OidcClient::new(
            OidcConfig {
                issuer_url: base_url.clone(),
                client_id: "roc-client".into(),
                client_secret: None,
                redirect_uri: "http://127.0.0.1:3000/auth/callback".into(),
                scopes: "openid profile email".into(),
                cookie_name: "auth_token".into(),
                secure_cookies: false,
                authorize_override: None,
                token_override: None,
                logout_override: None,
            },
            Arc::new(b"test-session-secret".to_vec()),
        )
        .unwrap();

        // 1. Start login (discovers endpoints, emits S256 challenge & signed HttpOnly oidc_tx cookie)
        let (auth_url, tx_set_cookie) = oidc.start_login(Some("/?view=trades")).await.unwrap();
        assert!(auth_url.starts_with(&format!("{base_url}/authorize?")));
        assert!(auth_url.contains("code_challenge_method=S256"));
        assert!(tx_set_cookie.contains("HttpOnly"));

        // Extract state & code_challenge from redirect URL
        let query = auth_url.split_once('?').unwrap().1;
        let mut params = std::collections::HashMap::new();
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                params.insert(k, v);
            }
        }
        let state = params["state"];
        *expected_challenge.lock().unwrap() = Some(params["code_challenge"].to_owned());
        let tx_cookie_kv = tx_set_cookie.split(';').next().unwrap();

        // 2. Callback with tampered state -> 401 Unauthorized
        let mut cb_headers = HeaderMap::new();
        cb_headers.insert(header::COOKIE, tx_cookie_kv.parse().unwrap());
        assert_eq!(
            oidc.finish_callback(&cb_headers, "auth-code-123", "wrong-state", &authn)
                .await,
            Err(StatusCode::UNAUTHORIZED)
        );

        // 3. Callback with valid state + PKCE verifier -> returns verified principal + auth_token cookie
        let (return_to, auth_set_cookie, clear_tx_cookie, principal) = oidc
            .finish_callback(&cb_headers, "auth-code-123", state, &authn)
            .await
            .expect("valid OIDC PKCE callback");
        assert_eq!(return_to, "/?view=trades");
        assert_eq!(principal.subject, "alice@oidc.io");
        assert_eq!(principal.role, "emea_desk");
        assert!(principal.role_locked);
        assert!(auth_set_cookie.starts_with("auth_token="));
        assert!(auth_set_cookie.contains("HttpOnly"));
        assert!(clear_tx_cookie.contains("Max-Age=0"));

        // 4. Subsequent request using the returned cookie authenticates cleanly!
        let mut authed_headers = HeaderMap::new();
        authed_headers.insert(
            header::COOKIE,
            auth_set_cookie.split(';').next().unwrap().parse().unwrap(),
        );
        let p2 = authn.authenticate(&authed_headers, "").await.unwrap();
        assert_eq!(p2.subject, "alice@oidc.io");
        assert_eq!(p2.role, "emea_desk");

        // 5. Logout clears cookie and redirects to discovered end_session_endpoint
        let (logout_target, clear_auth, _) = oidc.logout_redirect().await;
        assert_eq!(logout_target, format!("{base_url}/endsession"));
        assert!(clear_auth.contains("auth_token=;"));
        assert!(clear_auth.contains("Max-Age=0"));

        // 6. Auto-discovery resolves `jwks_uri` cleanly when advertised
        let jwks_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let jwks_addr = jwks_listener.local_addr().unwrap();
        let jwks_base = format!("http://{jwks_addr}");
        let jwks_base_c = jwks_base.clone();
        let jwks_app = Router::new().route(
            "/.well-known/openid-configuration",
            get(move || {
                let b = jwks_base_c.clone();
                async move {
                    Json(serde_json::json!({
                        "authorization_endpoint": format!("{b}/authorize"),
                        "token_endpoint": format!("{b}/token"),
                        "jwks_uri": format!("{b}/keys"),
                    }))
                }
            }),
        );
        let jwks_task = tokio::spawn(async move {
            let _ = axum::serve(jwks_listener, jwks_app).await;
        });
        let http = reqwest::Client::new();
        let disc_cache = Arc::new(RwLock::new(None));
        let discovered = resolve_jwks_url(None, Some(&jwks_base), &http, &disc_cache).await;
        assert_eq!(discovered.as_deref(), Some(format!("{jwks_base}/keys").as_str()));
        jwks_task.abort();

        idp_task.abort();
    }
}
