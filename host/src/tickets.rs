use anyhow::{anyhow, bail, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

fn default_role() -> String {
    "admin".to_owned()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightTicketClaims {
    pub session_id: String,
    #[serde(default)]
    pub principal: String,
    #[serde(default = "default_role")]
    pub role: String,
    pub dataset: String,
    pub filter: String,
    pub exp_unix: u64,
}

#[derive(Clone)]
pub struct TicketSigner {
    secret: Vec<u8>,
}

impl TicketSigner {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Self {
            secret: secret.into(),
        }
    }

    /// Mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` for the default `"admin"` role.
    #[allow(dead_code)]
    pub fn mint(
        &self,
        session_id: String,
        dataset: String,
        filter: String,
        ttl_secs: u64,
    ) -> Result<String> {
        self.mint_for_role(session_id, "admin".to_owned(), dataset, filter, ttl_secs)
    }

    /// Mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` binding the principal's Cedar role.
    #[allow(dead_code)]
    pub fn mint_for_role(
        &self,
        session_id: String,
        role: String,
        dataset: String,
        filter: String,
        ttl_secs: u64,
    ) -> Result<String> {
        let principal = role.clone();
        self.mint_for_principal(session_id, principal, role, dataset, filter, ttl_secs)
    }

    /// Mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` binding both the authenticated
    /// principal (`User::"<principal>"`) and normalized Cedar `role`.
    pub fn mint_for_principal(
        &self,
        session_id: String,
        principal: String,
        role: String,
        dataset: String,
        filter: String,
        ttl_secs: u64,
    ) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let claims = FlightTicketClaims {
            session_id,
            principal,
            role,
            dataset,
            filter,
            exp_unix: now + ttl_secs,
        };

        let payload_bytes = serde_json::to_vec(&claims)?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(&payload_bytes);

        let mut mac = HmacSha256::new_from_slice(&self.secret)?;
        mac.update(payload_b64.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());

        Ok(format!("{payload_b64}.{sig_b64}"))
    }

    /// Constant-time HMAC verification + expiry check.
    /// Returns both parsed claims and the raw JSON bytes to forward to Arrow Flight.
    pub fn verify(&self, token: &str) -> Result<(FlightTicketClaims, Vec<u8>)> {
        let (payload_b64, sig_b64) = token
            .split_once('.')
            .ok_or_else(|| anyhow!("malformed ticket"))?;

        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64)?;
        let mut mac = HmacSha256::new_from_slice(&self.secret)?;
        mac.update(payload_b64.as_bytes());
        mac.verify_slice(&sig_bytes)
            .map_err(|_| anyhow!("invalid ticket signature"))?;

        let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64)?;
        let claims: FlightTicketClaims = serde_json::from_slice(&payload_bytes)?;

        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        if claims.exp_unix < now {
            bail!("ticket expired");
        }

        Ok((claims, payload_bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_and_verify_ticket() {
        let signer = TicketSigner::new("test-secret");
        let token = signer
            .mint("sess1".into(), "common".into(), "{}".into(), 60)
            .expect("mint");
        let (claims, raw) = signer.verify(&token).expect("verify");
        assert_eq!(claims.session_id, "sess1");
        assert_eq!(claims.dataset, "common");
        assert!(!raw.is_empty());
    }

    #[test]
    fn rejects_tampered_ticket() {
        let signer = TicketSigner::new("test-secret");
        let token = signer
            .mint("sess1".into(), "common".into(), "{}".into(), 60)
            .expect("mint");
        let mut tampered = token.clone();
        tampered.push('x');
        assert!(signer.verify(&tampered).is_err());

        let other = TicketSigner::new("wrong-secret");
        assert!(other.verify(&token).is_err());
    }
}
