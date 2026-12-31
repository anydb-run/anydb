//! Server-side SCRAM secret parsing, generation, and proof verification.

use core::fmt;
use std::borrow::Cow;

use itoa::Buffer;

use super::{
  SCRAM_KEY_LEN, SCRAM_MAX_ITERATION, SCRAM_MAX_SALT_LEN, SCRAM_MIN_ITERATION, ScramError,
  ScramResult,
  crypto::{
    base64_decode_array, base64_decode_salt, base64_encode, base64_encode_into, ct_eq,
    hmac_sha256_parts, pbkdf2_sha256, prepared_password, sha256, wipe_bytes,
  },
};

const VERIFIER_PREFIX: &str = "SCRAM-SHA-256$";

/// PostgreSQL `pg_authid.rolpassword` SCRAM verifier.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerSecret {
  iteration_count: u32,
  salt_base64: Box<str>,
  stored_key: [u8; SCRAM_KEY_LEN],
  server_key: [u8; SCRAM_KEY_LEN],
}

impl Drop for ServerSecret {
  fn drop(&mut self) {
    wipe_bytes(&mut self.stored_key);
    wipe_bytes(&mut self.server_key);
  }
}

impl fmt::Debug for ServerSecret {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ServerSecret")
      .field("iteration_count", &self.iteration_count)
      .field("salt_base64", &self.salt_base64)
      .finish_non_exhaustive()
  }
}

impl ServerSecret {
  /// Parses `SCRAM-SHA-256$<iterations>:<salt>$<stored_key>:<server_key>`.
  pub fn parse(input: &str) -> ScramResult<Self> {
    let rest = input
      .strip_prefix(VERIFIER_PREFIX)
      .ok_or(ScramError::BadSecret)?;
    let (param, key_raw) = rest.split_once('$').ok_or(ScramError::BadSecret)?;
    let (iteration_count, salt_base64) = param.split_once(':').ok_or(ScramError::BadSecret)?;
    let (stored_key, server_key) = key_raw.split_once(':').ok_or(ScramError::BadSecret)?;
    let iteration_count = super::message::parse_iteration(iteration_count)?;
    let mut salt_buf = [0_u8; SCRAM_MAX_SALT_LEN];
    base64_decode_salt(salt_base64.as_bytes(), &mut salt_buf).map_err(|err| match err {
      ScramError::BadMessage => ScramError::BadSecret,
      other => other,
    })?;
    Ok(Self {
      iteration_count,
      salt_base64: salt_base64.into(),
      stored_key: base64_decode_array(stored_key.as_bytes())?,
      server_key: base64_decode_array(server_key.as_bytes())?,
    })
  }

  /// Derives a verifier from a cleartext password and salt.
  ///
  /// Note: PBKDF2-HMAC-SHA256 up to `SCRAM_MAX_ITERATION` (`1_000_000`) is
  /// CPU-bound and can block for seconds on a single core; invoke it on a
  /// blocking worker pool rather than an async event loop.
  pub fn from_password(password: &[u8], salt: &[u8], iteration_count: u32) -> ScramResult<Self> {
    if !(SCRAM_MIN_ITERATION..=SCRAM_MAX_ITERATION).contains(&iteration_count) {
      return Err(ScramError::BadIterationCount);
    }
    if salt.is_empty() || salt.len() > SCRAM_MAX_SALT_LEN {
      return Err(ScramError::BadSecret);
    }
    let mut prepared = prepared_password(password);
    let mut salted = pbkdf2_sha256(prepared.as_ref(), salt, iteration_count);
    if let Cow::Owned(ref mut owned) = prepared {
      wipe_bytes(owned);
    }
    let mut client_key = hmac_sha256_parts(&salted, &[&b"Client Key"[..]]);
    let stored_key = sha256(&client_key);
    let server_key = hmac_sha256_parts(&salted, &[&b"Server Key"[..]]);
    wipe_bytes(&mut salted);
    wipe_bytes(&mut client_key);
    Ok(Self {
      iteration_count,
      salt_base64: base64_encode(salt).into(),
      stored_key,
      server_key,
    })
  }

  /// Iteration count.
  #[inline]
  #[must_use]
  pub fn iteration_count(&self) -> u32 {
    self.iteration_count
  }

  /// Base64 encoded salt.
  #[inline]
  #[must_use]
  pub fn salt_base64(&self) -> &str {
    &self.salt_base64
  }

  /// Renders the PostgreSQL verifier string.
  #[must_use]
  pub fn encode(&self) -> String {
    let mut out = String::with_capacity(128);
    out.push_str(VERIFIER_PREFIX);
    out.push_str(Buffer::new().format(self.iteration_count));
    out.push(':');
    out.push_str(&self.salt_base64);
    out.push('$');
    base64_encode_into(&self.stored_key, &mut out);
    out.push(':');
    base64_encode_into(&self.server_key, &mut out);
    out
  }

  /// Verifies the client proof and derives the signature the client expects.
  ///
  /// `auth_part_li` holds `client-first-bare`, `,`, `server-first-message`,
  /// `,`, and `client-final-without-proof` so the caller avoids concatenation.
  pub(crate) fn finish(
    &self,
    auth_part_li: &[&[u8]],
    proof: &[u8; SCRAM_KEY_LEN],
  ) -> ScramResult<[u8; SCRAM_KEY_LEN]> {
    let client_signature = hmac_sha256_parts(&self.stored_key, auth_part_li);
    let mut client_key = [0_u8; SCRAM_KEY_LEN];
    for (out, (proof, signature)) in client_key
      .iter_mut()
      .zip(proof.iter().zip(client_signature.iter()))
    {
      *out = proof ^ signature;
    }
    let mut computed = sha256(&client_key);
    wipe_bytes(&mut client_key);
    let matched = ct_eq(&computed, &self.stored_key);
    wipe_bytes(&mut computed);
    if !matched {
      return Err(ScramError::AuthFailed);
    }
    Ok(hmac_sha256_parts(&self.server_key, auth_part_li))
  }
}
