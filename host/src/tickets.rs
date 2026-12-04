//! HMAC-SHA256 secret envelope, validated `SessionId`, and compile-time
//! security typestates (`SignedTicket`, `VerifiedTicket`, `AuthorizedTicket`).

use crate::authz::{AuthorizedFilter, AuthzAction, AuthzError, CedarAuthorizer};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, KeyInit, Mac};
pub use query_core::{FlightRpc, FlightTicketClaims, SqlTableScope};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use sha2::Sha256;
use std::{
    collections::HashMap,
    fmt,
    str::FromStr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Error)]
pub enum TicketError {
    #[error("HMAC secret must not be empty")]
    EmptySecret,
    #[error("invalid session ID")]
    InvalidSessionId,
    #[error("malformed signed token")]
    Malformed,
    #[error("invalid HMAC signature")]
    InvalidSignature,
    #[error("base64 decode error: {0}")]
    Base64(#[from] base64::DecodeError),
    #[error("JSON codec error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ticket expired (exp={exp_unix}, now={now_unix})")]
    Expired { exp_unix: u64, now_unix: u64 },
    #[error("system clock precedes UNIX epoch")]
    Clock,
}

// ---------------------------------------------------------------------------
// Validated Boundary Newtypes
// ---------------------------------------------------------------------------

/// Validated per-tab session identifier (`[A-Za-z0-9_-]{1,64}`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct SessionId(String);

impl SessionId {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, TicketError> {
        let s = raw.as_ref();
        if !s.is_empty()
            && s.len() <= 64
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            Ok(Self(s.to_owned()))
        } else {
            Err(TicketError::InvalidSessionId)
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SessionId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for SessionId {
    type Err = TicketError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<String> for SessionId {
    type Error = TicketError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl<'de> Deserialize<'de> for SessionId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(s).map_err(serde::de::Error::custom)
    }
}

/// Non-empty HMAC signing key with redacted `Debug` output.
///
/// Provides the single canonical `<base64url(json)>.<base64url(hmac_sha256)>`
/// envelope used by both Flight tickets (`tickets.rs`) and OIDC transaction
/// cookies (`authn.rs`).
#[derive(Clone)]
pub struct HmacSecret(Arc<[u8]>);

impl fmt::Debug for HmacSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HmacSecret([REDACTED])")
    }
}

impl HmacSecret {
    pub fn try_new(bytes: impl Into<Vec<u8>>) -> Result<Self, TicketError> {
        let v: Vec<u8> = bytes.into();
        if v.is_empty() {
            return Err(TicketError::EmptySecret);
        }
        Ok(Self(Arc::from(v)))
    }

    pub fn sign_envelope<T: Serialize>(&self, payload: &T) -> Result<String, TicketError> {
        let payload_bytes = serde_json::to_vec(payload)?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(&payload_bytes);
        let mut mac =
            HmacSha256::new_from_slice(&self.0).expect("HMAC-SHA256 accepts any key length");
        mac.update(payload_b64.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        Ok(format!("{payload_b64}.{sig_b64}"))
    }

    pub fn verify_envelope<T: DeserializeOwned>(
        &self,
        token: &str,
    ) -> Result<(T, Vec<u8>), TicketError> {
        let (payload_b64, sig_b64) = token.split_once('.').ok_or(TicketError::Malformed)?;
        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64)?;
        let mut mac =
            HmacSha256::new_from_slice(&self.0).expect("HMAC-SHA256 accepts any key length");
        mac.update(payload_b64.as_bytes());
        mac.verify_slice(&sig_bytes)
            .map_err(|_| TicketError::InvalidSignature)?;
        let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64)?;
        let parsed: T = serde_json::from_slice(&payload_bytes)?;
        Ok((parsed, payload_bytes))
    }

    /// Computes a keyed HMAC-SHA256 digest across the given byte slices without
    /// exposing the underlying secret key material.
    pub fn mac_bytes(&self, chunks: &[&[u8]]) -> [u8; 32] {
        let mut mac =
            HmacSha256::new_from_slice(&self.0).expect("HMAC-SHA256 accepts any key length");
        for chunk in chunks {
            mac.update(chunk);
        }
        mac.finalize().into_bytes().into()
    }
}

// ---------------------------------------------------------------------------
// Sealed Ticket Typestates: SignedTicket -> VerifiedTicket -> AuthorizedTicket
// ---------------------------------------------------------------------------

/// Opaque HMAC-signed ticket string returned exclusively by [`TicketSigner::mint`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedTicket(String);

impl SignedTicket {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for SignedTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Ticket request requiring a Cedar-[`AuthorizedFilter`] (making it a compile
/// error to mint a Flight ticket from an un-hardened client filter string).
pub struct TicketRequest<'a> {
    pub session_id: &'a SessionId,
    pub principal: &'a str,
    pub role: &'a str,
    pub dataset: &'a str,
    pub filter: AuthorizedFilter,
    pub ttl: Duration,
}

/// Cryptographically verified, unexpired ticket — constructible *exclusively*
/// via [`TicketSigner::verify`].
#[derive(Debug, Clone)]
pub struct VerifiedTicket {
    claims: FlightTicketClaims,
}

impl VerifiedTicket {
    pub fn claims(&self) -> &FlightTicketClaims {
        &self.claims
    }

    pub fn effective_principal(&self) -> &str {
        if self.claims.principal.trim().is_empty() {
            &self.claims.role
        } else {
            &self.claims.principal
        }
    }

    /// Re-authorizes this verified ticket against the live Cedar PDP (catching
    /// hot-reloaded policy changes) and hardens its filter JSON with Cedar RLS
    /// predicates, returning an [`AuthorizedTicket`].
    pub fn authorize(
        self,
        authz: &CedarAuthorizer,
        action: AuthzAction,
    ) -> Result<AuthorizedTicket, TicketAuthzError> {
        let eff_principal = self.effective_principal().to_owned();
        let hardened = authz.authorize_filter(
            &eff_principal,
            &self.claims.role,
            action,
            &self.claims.dataset,
            &self.claims.filter,
        )?;
        let mut claims = self.claims;
        claims.filter = hardened.into_string();
        Ok(AuthorizedTicket { claims })
    }
}

#[derive(Debug, Error)]
pub enum TicketAuthzError {
    #[error(transparent)]
    Authz(#[from] AuthzError),
    #[error(transparent)]
    Ticket(#[from] TicketError),
}

/// Both HMAC-verified AND live-Cedar-authorized ticket with RLS-hardened filter.
///
/// Downstream streaming (`flight_ws.rs`) and export (`lib.rs`) handlers accept
/// [`AuthorizedTicket`] directly, guaranteeing at compile time that neither
/// HMAC verification nor live Cedar RLS enforcement can be bypassed.
#[derive(Debug, Clone)]
pub struct AuthorizedTicket {
    claims: FlightTicketClaims,
}

impl AuthorizedTicket {
    pub fn claims(&self) -> &FlightTicketClaims {
        &self.claims
    }

    pub fn effective_principal(&self) -> &str {
        if self.claims.principal.trim().is_empty() {
            &self.claims.role
        } else {
            &self.claims.principal
        }
    }

    /// Serializes a typed Flight pushdown ticket payload carrying RPC mode,
    /// Cedar CLS `denied_columns`, and/or Cedar SQL table scopes.
    pub fn encode_for_flight(
        &self,
        rpc: Option<FlightRpc>,
        denied_columns: Vec<String>,
        sql_scopes: Option<HashMap<String, SqlTableScope>>,
    ) -> Result<Vec<u8>, TicketError> {
        let mut enriched = self.claims.clone();
        enriched.rpc = rpc;
        enriched.denied_columns = denied_columns;
        enriched.sql_scopes = sql_scopes;
        Ok(serde_json::to_vec(&enriched)?)
    }
}

#[derive(Clone)]
pub struct TicketSigner {
    secret: HmacSecret,
}

impl TicketSigner {
    pub fn from_secret(secret: HmacSecret) -> Self {
        Self { secret }
    }

    #[cfg(test)]
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        let bytes = secret.into();
        let secret = HmacSecret::try_new(bytes).expect("TICKET_SECRET must not be empty");
        Self { secret }
    }

    /// Mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` from a
    /// Cedar-[`AuthorizedFilter`] and bounded [`Duration`].
    pub fn mint(&self, req: TicketRequest<'_>) -> Result<SignedTicket, TicketError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TicketError::Clock)?
            .as_secs();
        let claims = FlightTicketClaims {
            session_id: req.session_id.as_str().to_owned(),
            principal: req.principal.to_owned(),
            role: req.role.to_owned(),
            dataset: req.dataset.to_owned(),
            filter: req.filter.into_string(),
            exp_unix: now.saturating_add(req.ttl.as_secs()),
            rpc: None,
            denied_columns: Vec::new(),
            sql_scopes: None,
        };
        let token = self.secret.sign_envelope(&claims)?;
        Ok(SignedTicket(token))
    }

    /// Constant-time HMAC verification + expiry check returning a sealed [`VerifiedTicket`].
    pub fn verify(&self, token: &str) -> Result<VerifiedTicket, TicketError> {
        let (claims, _): (FlightTicketClaims, Vec<u8>) = self.secret.verify_envelope(token)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TicketError::Clock)?
            .as_secs();
        if claims.exp_unix < now {
            return Err(TicketError::Expired {
                exp_unix: claims.exp_unix,
                now_unix: now,
            });
        }
        Ok(VerifiedTicket { claims })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_and_verify_ticket() {
        let authz = CedarAuthorizer::load(None).unwrap();
        let signer = TicketSigner::new(b"test-secret-key".to_vec());
        let sid = SessionId::parse("s_123").unwrap();
        let filter = authz
            .authorize_filter(
                "admin",
                "admin",
                AuthzAction::Query,
                "equity-000.csv",
                r#"{"predicates":[]}"#,
            )
            .unwrap();
        let token = signer
            .mint(TicketRequest {
                session_id: &sid,
                principal: "admin",
                role: "admin",
                dataset: "equity-000.csv",
                filter,
                ttl: Duration::from_secs(60),
            })
            .unwrap();

        let verified = signer.verify(token.as_str()).unwrap();
        assert_eq!(verified.claims().session_id, "s_123");
        assert_eq!(verified.claims().role, "admin");
        assert_eq!(verified.claims().dataset, "equity-000.csv");

        let authorized = verified.authorize(&authz, AuthzAction::Query).unwrap();
        let flight_bytes = authorized
            .encode_for_flight(Some(FlightRpc::PageMeta), vec!["par_value".into()], None)
            .unwrap();
        let decoded: FlightTicketClaims = serde_json::from_slice(&flight_bytes).unwrap();
        assert_eq!(decoded.rpc, Some(FlightRpc::PageMeta));
        assert_eq!(decoded.denied_columns, vec!["par_value".to_owned()]);
    }

    #[test]
    fn rejects_tampered_ticket_and_empty_secret() {
        assert!(matches!(
            HmacSecret::try_new(Vec::new()),
            Err(TicketError::EmptySecret)
        ));
        let authz = CedarAuthorizer::load(None).unwrap();
        let signer = TicketSigner::new(b"test-secret-key".to_vec());
        let sid = SessionId::parse("s_123").unwrap();
        let filter = authz
            .authorize_filter("admin", "admin", AuthzAction::Query, "equity-000.csv", "")
            .unwrap();
        let token = signer
            .mint(TicketRequest {
                session_id: &sid,
                principal: "admin",
                role: "admin",
                dataset: "equity-000.csv",
                filter,
                ttl: Duration::from_secs(60),
            })
            .unwrap();
        let tampered = format!("{}x", token.as_str());
        assert!(matches!(
            signer.verify(&tampered),
            Err(TicketError::InvalidSignature | TicketError::Base64(_))
        ));
        assert!(SessionId::parse("bad/session").is_err());
    }
}
