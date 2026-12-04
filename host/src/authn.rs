//! Optional JWT / OIDC Authentication (`AUTH_JWT_SECRET` HS256 or `AUTH_JWKS_URL` RS256/ES256).
//!
//! - When neither `AUTH_JWT_SECRET` nor `AUTH_JWKS_URL` is configured, operates in zero-config
//!   dev/gateway mode (`X-Auth-Role` > `?role=` > interactive switcher).
//! - When JWT/OIDC auth IS configured, verifies `Authorization: Bearer <jwt>` or
//!   `Cookie: <AUTH_COOKIE_NAME>=<jwt>` (default `auth_token`), extracts `sub` and `role`
//!   (or `roles[0]` / `groups[0]`), binds the Cedar principal `User::"<sub>"` in `Role::"<role>"`,
//!   and locks the session role (`AuthMethod::Jwt`) so client `/set-role` requests are denied.

use crate::{authz::CedarAuthorizer, security::DeployEnv, tickets::HmacSecret};
use anyhow::{Context, Result};
use axum::http::{HeaderMap, StatusCode, header};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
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
use thiserror::Error;
use tokio::sync::RwLock;

static OIDC_NONCE_SEQ: AtomicU64 = AtomicU64::new(1);
const OIDC_TX_COOKIE_NAME: &str = "oidc_tx";
const OIDC_TX_TTL_SECS: u64 = 300;
const DEFAULT_AUTH_COOKIE_NAME: &str = "auth_token";
const JWKS_CACHE_TTL: Duration = Duration::from_secs(300);

// ---------------------------------------------------------------------------
// Domain Errors, ADTs & Boundary Newtypes
// ---------------------------------------------------------------------------

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AuthError {
    #[error("missing or empty OIDC callback parameters")]
    InvalidCallbackParams,
    #[error("authentication failed")]
    Unauthorized,
    #[error("upstream OIDC identity provider error")]
    UpstreamProvider,
}

impl From<AuthError> for StatusCode {
    fn from(err: AuthError) -> Self {
        match err {
            AuthError::InvalidCallbackParams => StatusCode::BAD_REQUEST,
            AuthError::Unauthorized => StatusCode::UNAUTHORIZED,
            AuthError::UpstreamProvider => StatusCode::BAD_GATEWAY,
        }
    }
}

/// How the caller's identity was established; encodes role-locking directly in the type.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum AuthMethod {
    Jwt,
    TrustedHeader { role_locked: bool },
    Demo,
}

impl AuthMethod {
    pub const fn is_role_locked(self) -> bool {
        match self {
            Self::Jwt => true,
            Self::TrustedHeader { role_locked } => role_locked,
            Self::Demo => false,
        }
    }

    #[cfg(test)]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Jwt => "jwt",
            Self::TrustedHeader { .. } => "header",
            Self::Demo => "demo",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedPrincipal {
    pub subject: String,
    pub role: String,
    pub method: AuthMethod,
}

impl AuthenticatedPrincipal {
    pub const fn is_role_locked(&self) -> bool {
        self.method.is_role_locked()
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum CookieSecurity {
    Secure,
    InsecureDev,
}

impl From<DeployEnv> for CookieSecurity {
    fn from(env: DeployEnv) -> Self {
        match env {
            DeployEnv::Production => Self::Secure,
            DeployEnv::Development => Self::InsecureDev,
        }
    }
}

/// Sanitized same-origin relative redirect target (guaranteed leading `/`, never `//`, no CRLF).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafeReturnPath(String);

impl SafeReturnPath {
    pub fn parse_or_root(raw: Option<&str>) -> Self {
        let trimmed = raw.unwrap_or("/").trim();
        if trimmed.starts_with('/') && !trimmed.starts_with("//") && !trimmed.contains(['\r', '\n'])
        {
            Self(trimmed.to_owned())
        } else {
            Self("/".to_owned())
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// PKCE code verifier paired with its `S256` challenge derivation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PkceVerifier(String);

#[derive(Debug, Clone, PartialEq, Eq)]
struct PkceChallenge(String);

impl PkceVerifier {
    fn generate(secret: &HmacSecret) -> Self {
        Self(generate_random_b64url(secret, 32))
    }

    fn s256_challenge(&self) -> PkceChallenge {
        PkceChallenge(pkce_s256_challenge(&self.0))
    }

    fn into_string(self) -> String {
        self.0
    }
}

impl PkceChallenge {
    fn as_str(&self) -> &str {
        &self.0
    }
}

/// Named outcome of `OidcClient::start_login`.
#[derive(Debug, Clone)]
pub struct OidcLoginRedirect {
    pub authorize_url: String,
    pub tx_set_cookie: String,
}

/// Named outcome of `OidcClient::finish_callback`.
#[derive(Debug, Clone)]
pub struct OidcCallbackOutcome {
    pub return_to: SafeReturnPath,
    pub auth_set_cookie: String,
    pub clear_tx_cookie: String,
    pub principal: AuthenticatedPrincipal,
}

/// Named outcome of `OidcClient::logout_redirect`.
#[derive(Debug, Clone)]
pub struct OidcLogoutRedirect {
    pub target_url: String,
    pub clear_auth_cookie: String,
    pub clear_tx_cookie: String,
}

// ---------------------------------------------------------------------------
// JWT / JWKS Authenticator ADTs
// ---------------------------------------------------------------------------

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

struct JwtConfig {
    issuer: Option<String>,
    audience: Option<String>,
    cookie_name: String,
}

impl JwtConfig {
    fn new(issuer: Option<String>, audience: Option<String>, cookie_name: Option<String>) -> Self {
        Self {
            issuer: issuer.filter(|s| !s.trim().is_empty()),
            audience: audience.filter(|s| !s.trim().is_empty()),
            cookie_name: cookie_name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_AUTH_COOKIE_NAME.to_owned()),
        }
    }
}

enum JwksSource {
    StaticUrl(String),
    OidcDiscovery {
        issuer_url: String,
        discovered_uri: Arc<RwLock<Option<(Instant, String)>>>,
    },
}

impl JwksSource {
    async fn resolve_url(&self, http: &reqwest::Client) -> Option<String> {
        match self {
            Self::StaticUrl(url) => Some(url.clone()),
            Self::OidcDiscovery {
                issuer_url,
                discovered_uri,
            } => {
                if let Some((fetched_at, url)) = discovered_uri.read().await.as_ref()
                    && fetched_at.elapsed() < JWKS_CACHE_TTL
                {
                    return Some(url.clone());
                }
                let well_known = format!(
                    "{}/.well-known/openid-configuration",
                    issuer_url.trim_end_matches('/')
                );
                let resp = http.get(&well_known).send().await.ok()?;
                if !resp.status().is_success() {
                    return None;
                }
                let doc: OidcEndpoints = resp.json().await.ok()?;
                let jwks = doc.jwks_uri.filter(|s| !s.trim().is_empty())?;
                *discovered_uri.write().await = Some((Instant::now(), jwks.clone()));
                Some(jwks)
            }
        }
    }
}

enum JwtVerifier {
    Hs256(DecodingKey),
    Jwks {
        source: JwksSource,
        http: reqwest::Client,
        cache: Arc<RwLock<Option<(Instant, JwkSet)>>>,
    },
}

enum AuthMode {
    Disabled {
        lock_header_role: bool,
    },
    Jwt {
        cfg: JwtConfig,
        verifier: JwtVerifier,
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
            mode: Arc::new(AuthMode::Jwt {
                cfg: JwtConfig::new(issuer, audience, cookie_name),
                verifier: JwtVerifier::Hs256(
                    DecodingKey::from_secret(secret.as_bytes())
                        .expect("HS256 JWT secret must be valid"),
                ),
            }),
        }
    }

    pub fn from_env() -> Result<Self> {
        let issuer = env_non_empty("AUTH_JWT_ISSUER");
        let audience = env_non_empty("AUTH_JWT_AUDIENCE");
        let cookie_name = env_non_empty("AUTH_COOKIE_NAME");

        if let Some(jwks_url) = env_non_empty("AUTH_JWKS_URL") {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .context("failed to build HTTP client for AUTH_JWKS_URL")?;
            return Ok(Self {
                mode: Arc::new(AuthMode::Jwt {
                    cfg: JwtConfig::new(issuer, audience, cookie_name),
                    verifier: JwtVerifier::Jwks {
                        source: JwksSource::StaticUrl(jwks_url),
                        http,
                        cache: Arc::new(RwLock::new(None)),
                    },
                }),
            });
        }

        if let Some(secret) = env_non_empty("AUTH_JWT_SECRET") {
            return Ok(Self::from_hs256(&secret, issuer, audience, cookie_name));
        }

        // Zero-boilerplate OIDC JWKS auto-discovery: if OIDC_ISSUER_URL is set without an
        // explicit AUTH_JWKS_URL or AUTH_JWT_SECRET, discover `jwks_uri` automatically.
        if let Some(oidc_issuer) = env_non_empty("OIDC_ISSUER_URL") {
            let norm_issuer = oidc_issuer.trim_end_matches('/').to_owned();
            let eff_audience = audience.or_else(|| env_non_empty("OIDC_CLIENT_ID"));
            return Self::from_oidc_discovery(
                norm_issuer.clone(),
                issuer.or(Some(norm_issuer)),
                eff_audience,
                cookie_name,
            );
        }

        let lock_header_role = env_non_empty("AUTH_LOCK_ROLE")
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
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
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .context("failed to build HTTP client for OIDC JWKS discovery")?;
        Ok(Self {
            mode: Arc::new(AuthMode::Jwt {
                cfg: JwtConfig::new(issuer, audience, cookie_name),
                verifier: JwtVerifier::Jwks {
                    source: JwksSource::OidcDiscovery {
                        issuer_url: oidc_issuer.trim().trim_end_matches('/').to_owned(),
                        discovered_uri: Arc::new(RwLock::new(None)),
                    },
                    http,
                    cache: Arc::new(RwLock::new(None)),
                },
            }),
        })
    }

    pub fn mode_label(&self) -> &'static str {
        match self.mode.as_ref() {
            AuthMode::Disabled { .. } => "header_or_demo",
            AuthMode::Jwt {
                verifier: JwtVerifier::Hs256(_),
                ..
            } => "jwt_hs256",
            AuthMode::Jwt {
                verifier: JwtVerifier::Jwks { .. },
                ..
            } => "oidc_jwks",
        }
    }

    pub fn is_jwt_enabled(&self) -> bool {
        matches!(self.mode.as_ref(), AuthMode::Jwt { .. })
    }

    pub fn cookie_name(&self) -> &str {
        match self.mode.as_ref() {
            AuthMode::Disabled { .. } => DEFAULT_AUTH_COOKIE_NAME,
            AuthMode::Jwt { cfg, .. } => cfg.cookie_name.as_str(),
        }
    }

    /// Validates a raw JWT string against the configured HS256 or JWKS verifier and returns
    /// the verified Cedar `AuthenticatedPrincipal`.
    pub async fn verify_token(
        &self,
        token: &str,
    ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
        let AuthMode::Jwt { cfg, verifier } = self.mode.as_ref() else {
            return Err(AuthError::Unauthorized);
        };
        let header = decode_header(token).map_err(|_| AuthError::Unauthorized)?;
        let (alg, decoding_key) = match verifier {
            JwtVerifier::Hs256(key) => {
                let alg = match header.alg {
                    Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512 => header.alg,
                    _ => return Err(AuthError::Unauthorized),
                };
                (alg, key.clone())
            }
            JwtVerifier::Jwks {
                source,
                http,
                cache,
            } => {
                let alg = match header.alg {
                    Algorithm::RS256
                    | Algorithm::RS384
                    | Algorithm::RS512
                    | Algorithm::ES256
                    | Algorithm::ES384 => header.alg,
                    _ => return Err(AuthError::Unauthorized),
                };
                let resolved_jwks = source
                    .resolve_url(http)
                    .await
                    .ok_or(AuthError::Unauthorized)?;
                let jwk = fetch_jwk(&resolved_jwks, http, cache, header.kid.as_deref())
                    .await
                    .ok_or(AuthError::Unauthorized)?;
                let key = DecodingKey::from_jwk(&jwk).map_err(|_| AuthError::Unauthorized)?;
                (alg, key)
            }
        };

        let validation = build_validation(alg, cfg.issuer.as_deref(), cfg.audience.as_deref());
        let data = decode::<JwtClaims>(token, &decoding_key, &validation)
            .map_err(|_| AuthError::Unauthorized)?;
        Ok(principal_from_claims(data.claims))
    }

    /// Resolves the authenticated principal from HTTP headers (and optional boot query string).
    /// When JWT/OIDC is enabled, fails closed with `AuthError::Unauthorized` on missing or invalid JWTs.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
        boot_query: &str,
    ) -> std::result::Result<AuthenticatedPrincipal, AuthError> {
        match self.mode.as_ref() {
            AuthMode::Disabled { lock_header_role } => {
                if let Some(hdr) = header_non_empty(headers, "x-auth-role") {
                    let role = CedarAuthorizer::normalize_role(hdr);
                    let subject = header_non_empty(headers, "x-auth-user")
                        .map(sanitize_subject)
                        .unwrap_or_else(|| role.clone());
                    return Ok(AuthenticatedPrincipal {
                        subject,
                        role,
                        method: AuthMethod::TrustedHeader {
                            role_locked: *lock_header_role,
                        },
                    });
                }

                let role = CedarAuthorizer::normalize_role(extract_query_role(boot_query));
                Ok(AuthenticatedPrincipal {
                    subject: role.clone(),
                    role,
                    method: AuthMethod::Demo,
                })
            }
            AuthMode::Jwt { cfg, .. } => {
                let token =
                    extract_token(headers, &cfg.cookie_name).ok_or(AuthError::Unauthorized)?;
                self.verify_token(token).await
            }
        }
    }
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn header_non_empty<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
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
        .map(str::trim)
        .filter(|s| !s.is_empty());

    // Explicit role claim required: empty/missing role maps to "unassigned" so Cedar fails closed.
    let role = raw_role
        .map(CedarAuthorizer::normalize_role)
        .unwrap_or_else(|| "unassigned".to_owned());
    let subject = Some(claims.sub.trim())
        .filter(|s| !s.is_empty())
        .map(sanitize_subject)
        .unwrap_or_else(|| role.clone());

    AuthenticatedPrincipal {
        subject,
        role,
        method: AuthMethod::Jwt,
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
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|auth| {
            auth.strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| extract_cookie(headers, cookie_name))
}

fn extract_query_role(boot_query: &str) -> &str {
    boot_query
        .strip_prefix('?')
        .unwrap_or(boot_query)
        .split('&')
        .find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == "role").then_some(v.trim()).filter(|s| !s.is_empty())
        })
        .unwrap_or("admin")
}

async fn fetch_jwk(
    jwks_url: &str,
    http: &reqwest::Client,
    cache: &Arc<RwLock<Option<(Instant, JwkSet)>>>,
    kid: Option<&str>,
) -> Option<jsonwebtoken::jwk::Jwk> {
    if let Some((fetched_at, set)) = cache.read().await.as_ref()
        && fetched_at.elapsed() < JWKS_CACHE_TTL
        && let Some(found) = select_jwk(set, kid)
    {
        return Some(found);
    }
    let resp = http.get(jwks_url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let fresh: JwkSet = resp.json().await.ok()?;
    let found = select_jwk(&fresh, kid);
    *cache.write().await = Some((Instant::now(), fresh));
    found
}

fn select_jwk(set: &JwkSet, kid: Option<&str>) -> Option<jsonwebtoken::jwk::Jwk> {
    kid.map_or_else(|| set.keys.first().cloned(), |k| set.find(k).cloned())
}

// ---------------------------------------------------------------------------
// OIDC Authorization Code + PKCE (S256) Client
// ---------------------------------------------------------------------------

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
    pub cookie_security: CookieSecurity,
    pub authorize_override: Option<String>,
    pub token_override: Option<String>,
    pub logout_override: Option<String>,
}

/// Optional OIDC / OAuth2 Authorization Code + PKCE (`S256`) login client.
/// Uses an HMAC-signed `HttpOnly; SameSite=Lax` transaction cookie (`oidc_tx`, 300s TTL)
/// via [`HmacSecret`] so zero server-side state tables are required across horizontal replicas.
#[derive(Clone)]
pub struct OidcClient {
    cfg: Arc<OidcConfig>,
    signing_secret: HmacSecret,
    http: reqwest::Client,
    discovery_cache: Arc<RwLock<Option<(Instant, OidcEndpoints)>>>,
}

impl OidcClient {
    pub fn new(cfg: OidcConfig, signing_secret: HmacSecret) -> Result<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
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

    pub fn from_env(
        signing_secret: HmacSecret,
        cookie_security: CookieSecurity,
    ) -> Result<Option<Self>> {
        let (Some(issuer), Some(client_id), Some(redirect_uri)) = (
            env_non_empty("OIDC_ISSUER_URL"),
            env_non_empty("OIDC_CLIENT_ID"),
            env_non_empty("OIDC_REDIRECT_URI"),
        ) else {
            return Ok(None);
        };

        let cfg = OidcConfig {
            issuer_url: issuer.trim_end_matches('/').to_owned(),
            client_id,
            client_secret: env_non_empty("OIDC_CLIENT_SECRET"),
            redirect_uri,
            scopes: env_non_empty("OIDC_SCOPES")
                .unwrap_or_else(|| "openid profile email".to_owned()),
            cookie_name: env_non_empty("AUTH_COOKIE_NAME")
                .unwrap_or_else(|| DEFAULT_AUTH_COOKIE_NAME.to_owned()),
            cookie_security,
            authorize_override: env_non_empty("OIDC_AUTHORIZE_URL"),
            token_override: env_non_empty("OIDC_TOKEN_URL"),
            logout_override: env_non_empty("OIDC_LOGOUT_URL"),
        };
        Ok(Some(Self::new(cfg, signing_secret)?))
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

        if let Some((fetched_at, eps)) = self.discovery_cache.read().await.as_ref()
            && fetched_at.elapsed() < JWKS_CACHE_TTL
        {
            return Ok(eps.clone());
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
        let discovered: OidcEndpoints = resp
            .json()
            .await
            .context("invalid OIDC discovery JSON")?;
        let eps = OidcEndpoints {
            authorization_endpoint: self
                .cfg
                .authorize_override
                .clone()
                .unwrap_or(discovered.authorization_endpoint),
            token_endpoint: self
                .cfg
                .token_override
                .clone()
                .unwrap_or(discovered.token_endpoint),
            jwks_uri: discovered.jwks_uri,
            end_session_endpoint: self
                .cfg
                .logout_override
                .clone()
                .or(discovered.end_session_endpoint),
        };

        *self.discovery_cache.write().await = Some((Instant::now(), eps.clone()));
        Ok(eps)
    }

    /// Starts an OIDC Authorization Code + PKCE (`S256`) login flow.
    pub async fn start_login(&self, return_to_raw: Option<&str>) -> Result<OidcLoginRedirect> {
        let eps = self.discover().await?;
        let state = generate_random_b64url(&self.signing_secret, 24);
        let verifier = PkceVerifier::generate(&self.signing_secret);
        let challenge = verifier.s256_challenge();
        let return_to = SafeReturnPath::parse_or_root(return_to_raw);

        let tx = OidcTxPayload {
            state: state.clone(),
            code_verifier: verifier.into_string(),
            return_to: return_to.as_str().to_owned(),
            exp_unix: now_unix_secs() + OIDC_TX_TTL_SECS,
        };
        let signed_tx = self
            .signing_secret
            .sign_envelope(&tx)
            .context("failed to sign OIDC transaction cookie")?;
        let tx_set_cookie = format_cookie(
            OIDC_TX_COOKIE_NAME,
            &signed_tx,
            OIDC_TX_TTL_SECS,
            self.cfg.cookie_security,
        );

        let sep = if eps.authorization_endpoint.contains('?') {
            "&"
        } else {
            "?"
        };
        let authorize_url = format!(
            "{}{sep}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&code_challenge={}&code_challenge_method=S256",
            eps.authorization_endpoint,
            percent_encode_component(&self.cfg.client_id),
            percent_encode_component(&self.cfg.redirect_uri),
            percent_encode_component(&self.cfg.scopes),
            percent_encode_component(&state),
            percent_encode_component(challenge.as_str()),
        );
        Ok(OidcLoginRedirect {
            authorize_url,
            tx_set_cookie,
        })
    }

    /// Completes the OIDC `/auth/callback?code=...&state=...` exchange:
    /// verifies the signed `oidc_tx` cookie and CSRF `state`, exchanges `code` + PKCE
    /// `code_verifier` at the IdP's `token_endpoint`, and verifies the returned JWT via `authn`.
    pub async fn finish_callback(
        &self,
        headers: &HeaderMap,
        code: &str,
        state: &str,
        authn: &JwtAuthenticator,
    ) -> std::result::Result<OidcCallbackOutcome, AuthError> {
        if code.trim().is_empty() || state.trim().is_empty() {
            return Err(AuthError::InvalidCallbackParams);
        }
        let raw_tx = extract_cookie(headers, OIDC_TX_COOKIE_NAME).ok_or(AuthError::Unauthorized)?;
        let (tx, _): (OidcTxPayload, _) = self
            .signing_secret
            .verify_envelope(raw_tx)
            .map_err(|_| AuthError::Unauthorized)?;
        if tx.exp_unix < now_unix_secs() || !constant_time_eq(tx.state.as_bytes(), state.as_bytes())
        {
            return Err(AuthError::Unauthorized);
        }

        let eps = self
            .discover()
            .await
            .map_err(|_| AuthError::UpstreamProvider)?;
        let form_body = encode_form_urlencoded(
            [
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", self.cfg.redirect_uri.as_str()),
                ("client_id", self.cfg.client_id.as_str()),
                ("code_verifier", tx.code_verifier.as_str()),
            ]
            .into_iter()
            .chain(
                self.cfg
                    .client_secret
                    .as_deref()
                    .map(|secret| ("client_secret", secret)),
            ),
        );

        let resp = self
            .http
            .post(&eps.token_endpoint)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::ACCEPT, "application/json")
            .body(form_body)
            .send()
            .await
            .map_err(|_| AuthError::UpstreamProvider)?;
        if !resp.status().is_success() {
            return Err(AuthError::Unauthorized);
        }
        let tok_res: TokenEndpointResponse = resp
            .json()
            .await
            .map_err(|_| AuthError::UpstreamProvider)?;
        let raw_jwt = tok_res
            .id_token
            .or(tok_res.access_token)
            .filter(|s| !s.trim().is_empty())
            .ok_or(AuthError::Unauthorized)?;

        let principal = authn.verify_token(&raw_jwt).await?;
        let max_age = tok_res.expires_in.unwrap_or(3600).clamp(60, 86_400);
        let auth_set_cookie = format_cookie(
            &self.cfg.cookie_name,
            &raw_jwt,
            max_age,
            self.cfg.cookie_security,
        );
        let clear_tx_cookie = clear_cookie(OIDC_TX_COOKIE_NAME, self.cfg.cookie_security);
        Ok(OidcCallbackOutcome {
            return_to: SafeReturnPath::parse_or_root(Some(&tx.return_to)),
            auth_set_cookie,
            clear_tx_cookie,
            principal,
        })
    }

    /// Clears both `auth_token` and `oidc_tx` cookies and resolves the logout redirect target
    /// (`end_session_endpoint` when advertised by the IdP, else `/`).
    pub async fn logout_redirect(&self) -> OidcLogoutRedirect {
        let clear_auth_cookie = clear_cookie(&self.cfg.cookie_name, self.cfg.cookie_security);
        let clear_tx_cookie = clear_cookie(OIDC_TX_COOKIE_NAME, self.cfg.cookie_security);
        let target_url = self
            .discover()
            .await
            .ok()
            .and_then(|e| e.end_session_endpoint)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "/".to_owned());
        OidcLogoutRedirect {
            target_url,
            clear_auth_cookie,
            clear_tx_cookie,
        }
    }
}

pub fn clear_auth_cookie_header(cookie_name: &str, security: CookieSecurity) -> String {
    clear_cookie(cookie_name, security)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn generate_random_b64url(secret: &HmacSecret, byte_len: usize) -> String {
    let os_random = (|| -> Option<Vec<u8>> {
        #[cfg(unix)]
        {
            use std::io::Read;
            let mut buf = vec![0u8; byte_len];
            let mut f = std::fs::File::open("/dev/urandom").ok()?;
            f.read_exact(&mut buf).ok()?;
            Some(buf)
        }
        #[cfg(not(unix))]
        {
            None
        }
    })();

    let bytes = os_random.unwrap_or_else(|| {
        let seq = OIDC_NONCE_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let digest = secret.mac_bytes(&[
            &seq.to_le_bytes(),
            &nanos.to_le_bytes(),
            &std::process::id().to_le_bytes(),
        ]);
        digest.into_iter().cycle().take(byte_len).collect()
    });
    URL_SAFE_NO_PAD.encode(bytes)
}

pub(crate) fn pkce_s256_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .fold(0u8, |diff, (&x, &y)| diff | (x ^ y))
            == 0
}

fn extract_cookie<'a>(headers: &'a HeaderMap, cookie_name: &str) -> Option<&'a str> {
    headers
        .get(header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .find_map(|part| {
            let (k, v) = part.trim().split_once('=')?;
            (k.trim() == cookie_name)
                .then_some(v.trim())
                .filter(|val| !val.is_empty())
        })
}

fn format_cookie(name: &str, value: &str, max_age: u64, security: CookieSecurity) -> String {
    match security {
        CookieSecurity::Secure => {
            format!("{name}={value}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age}; Secure")
        }
        CookieSecurity::InsecureDev => {
            format!("{name}={value}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age}")
        }
    }
}

fn clear_cookie(name: &str, security: CookieSecurity) -> String {
    format_cookie(name, "", 0, security)
}

pub(crate) fn percent_encode_component(raw: &str) -> String {
    use std::fmt::Write as _;
    raw.bytes()
        .fold(String::with_capacity(raw.len()), |mut out, b| {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                out.push(b as char);
            } else {
                let _ = write!(&mut out, "%{b:02X}");
            }
            out
        })
}

fn encode_form_urlencoded<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> String {
    pairs
        .into_iter()
        .map(|(k, v)| {
            format!(
                "{}={}",
                percent_encode_component(k),
                percent_encode_component(v)
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde::Serialize;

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
            &EncodingKey::from_secret(secret.as_bytes()).unwrap(),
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
        assert!(p.is_role_locked());
        assert_eq!(p.method, AuthMethod::Jwt);
        assert_eq!(p.method.as_str(), "jwt");

        // 2. Cookie fallback succeeds
        let mut h_cookie = HeaderMap::new();
        h_cookie.insert(
            header::COOKIE,
            format!("other=1; auth_token={token}").parse().unwrap(),
        );
        let p2 = authn.authenticate(&h_cookie, "").await.unwrap();
        assert_eq!(p2.subject, "alice@desk.io");
        assert_eq!(p2.role, "emea_desk");

        // 3. Missing token -> Unauthorized
        assert_eq!(
            authn.authenticate(&HeaderMap::new(), "?role=admin").await,
            Err(AuthError::Unauthorized)
        );

        // 4. Wrong signature -> Unauthorized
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
            &EncodingKey::from_secret(b"wrong-key").unwrap(),
        )
        .unwrap();
        let mut h_bad = HeaderMap::new();
        h_bad.insert(
            header::AUTHORIZATION,
            format!("Bearer {bad_tok}").parse().unwrap(),
        );
        assert_eq!(
            authn.authenticate(&h_bad, "").await,
            Err(AuthError::Unauthorized)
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
            &EncodingKey::from_secret(secret.as_bytes()).unwrap(),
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
        use axum::{
            Json, Router,
            routing::{get, post},
        };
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
                        let form: std::collections::HashMap<&str, &str> =
                            body.split('&').filter_map(|p| p.split_once('=')).collect();
                        assert_eq!(form.get("grant_type").copied(), Some("authorization_code"));
                        assert_eq!(form.get("code").copied(), Some("auth-code-123"));
                        let verifier = form
                            .get("code_verifier")
                            .copied()
                            .expect("PKCE code_verifier required");
                        let expected = ch_lock.lock().unwrap().clone().unwrap();
                        assert_eq!(
                            pkce_s256_challenge(verifier),
                            expected,
                            "PKCE S256 verifier mismatch"
                        );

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
                            &EncodingKey::from_secret(jwt_secret.as_bytes()).unwrap(),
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
                cookie_security: CookieSecurity::InsecureDev,
                authorize_override: None,
                token_override: None,
                logout_override: None,
            },
            HmacSecret::try_new(b"test-session-secret".to_vec()).unwrap(),
        )
        .unwrap();

        // 1. Start login (discovers endpoints, emits S256 challenge & signed HttpOnly oidc_tx cookie)
        let login = oidc.start_login(Some("/?view=trades")).await.unwrap();
        assert!(login.authorize_url.starts_with(&format!("{base_url}/authorize?")));
        assert!(login.authorize_url.contains("code_challenge_method=S256"));
        assert!(login.tx_set_cookie.contains("HttpOnly"));

        // Extract state & code_challenge from redirect URL
        let query = login.authorize_url.split_once('?').unwrap().1;
        let params: std::collections::HashMap<&str, &str> =
            query.split('&').filter_map(|p| p.split_once('=')).collect();
        let state = params["state"];
        *expected_challenge.lock().unwrap() = Some(params["code_challenge"].to_owned());
        let tx_cookie_kv = login.tx_set_cookie.split(';').next().unwrap();

        // 2. Callback with tampered state -> Unauthorized
        let mut cb_headers = HeaderMap::new();
        cb_headers.insert(header::COOKIE, tx_cookie_kv.parse().unwrap());
        assert!(matches!(
            oidc.finish_callback(&cb_headers, "auth-code-123", "wrong-state", &authn)
                .await,
            Err(AuthError::Unauthorized)
        ));

        // 3. Callback with valid state + PKCE verifier -> returns verified principal + auth_token cookie
        let cb = oidc
            .finish_callback(&cb_headers, "auth-code-123", state, &authn)
            .await
            .expect("valid OIDC PKCE callback");
        assert_eq!(cb.return_to.as_str(), "/?view=trades");
        assert_eq!(cb.principal.subject, "alice@oidc.io");
        assert_eq!(cb.principal.role, "emea_desk");
        assert!(cb.principal.is_role_locked());
        assert!(cb.auth_set_cookie.starts_with("auth_token="));
        assert!(cb.auth_set_cookie.contains("HttpOnly"));
        assert!(cb.clear_tx_cookie.contains("Max-Age=0"));

        // 4. Subsequent request using the returned cookie authenticates cleanly!
        let mut authed_headers = HeaderMap::new();
        authed_headers.insert(
            header::COOKIE,
            cb.auth_set_cookie.split(';').next().unwrap().parse().unwrap(),
        );
        let p2 = authn.authenticate(&authed_headers, "").await.unwrap();
        assert_eq!(p2.subject, "alice@oidc.io");
        assert_eq!(p2.role, "emea_desk");

        // 5. Logout clears cookie and redirects to discovered end_session_endpoint
        let logout = oidc.logout_redirect().await;
        assert_eq!(logout.target_url, format!("{base_url}/endsession"));
        assert!(logout.clear_auth_cookie.contains("auth_token=;"));
        assert!(logout.clear_auth_cookie.contains("Max-Age=0"));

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
        let source = JwksSource::OidcDiscovery {
            issuer_url: jwks_base.clone(),
            discovered_uri: Arc::new(RwLock::new(None)),
        };
        let discovered = source.resolve_url(&http).await;
        assert_eq!(
            discovered.as_deref(),
            Some(format!("{jwks_base}/keys").as_str())
        );
        jwks_task.abort();

        idp_task.abort();
    }
}
