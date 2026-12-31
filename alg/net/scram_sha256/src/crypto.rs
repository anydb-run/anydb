//! Cryptographic primitives, random generators, SASLprep, and base64 helpers.

use core::str::from_utf8;
use std::borrow::Cow;

pub(crate) use crypto_base::{ct_eq, hmac_sha256_parts, sha256, wipe_bytes};
use sha2::Sha256;

use super::{
  SCRAM_KEY_LEN, SCRAM_MAX_NONCE_LEN, SCRAM_MAX_SALT_LEN, SCRAM_MAX_SIDE_NONCE_LEN,
  SCRAM_RAW_NONCE_LEN, SCRAM_SALT_LEN, ScramError, ScramResult,
};

/// Generates a random raw server or client nonce.
pub fn random_nonce() -> ScramResult<[u8; SCRAM_RAW_NONCE_LEN]> {
  let mut nonce = [0_u8; SCRAM_RAW_NONCE_LEN];
  getrandom::fill(&mut nonce).map_err(|_| ScramError::Random)?;
  Ok(nonce)
}

/// Generates a random salt.
pub fn random_salt() -> ScramResult<[u8; SCRAM_SALT_LEN]> {
  let mut salt = [0_u8; SCRAM_SALT_LEN];
  getrandom::fill(&mut salt).map_err(|_| ScramError::Random)?;
  Ok(salt)
}

/// Derives `SaltedPassword` with PBKDF2-HMAC-SHA256.
#[must_use]
pub(crate) fn pbkdf2_sha256(
  password: &[u8],
  salt: &[u8],
  iteration_count: u32,
) -> [u8; SCRAM_KEY_LEN] {
  let mut salted = [0_u8; SCRAM_KEY_LEN];
  pbkdf2::pbkdf2_hmac::<Sha256>(password, salt, iteration_count, &mut salted);
  salted
}

/// Applies SASLprep to a password, falling back to the raw bytes when the
/// password is not UTF-8 or contains characters prohibited by RFC 4013, which
/// matches PostgreSQL's `pg_saslprep` behavior.
pub(crate) fn prepared_password(password: &[u8]) -> Cow<'_, [u8]> {
  let Ok(text) = from_utf8(password) else {
    return Cow::Borrowed(password);
  };
  match stringprep::saslprep(text) {
    Ok(Cow::Borrowed(text)) => Cow::Borrowed(text.as_bytes()),
    Ok(Cow::Owned(text)) => Cow::Owned(text.into_bytes()),
    Err(_) => Cow::Borrowed(password),
  }
}

/// Whether a nonce only contains RFC 5802 printable characters (`0x21..=0x7e` excluding `,`)
/// and fits within `max_len`.
fn valid_nonce_with_max(nonce: &str, max_len: usize) -> bool {
  !nonce.is_empty()
    && nonce.len() <= max_len
    && nonce
      .bytes()
      .all(|byte| (0x21..=0x7e).contains(&byte) && byte != b',')
}

/// Whether a single-side (client or server) nonce is valid and within `SCRAM_MAX_SIDE_NONCE_LEN`.
pub(crate) fn valid_side_nonce(nonce: &str) -> bool {
  valid_nonce_with_max(nonce, SCRAM_MAX_SIDE_NONCE_LEN)
}

/// Whether a combined nonce is valid and within `SCRAM_MAX_NONCE_LEN`.
pub(crate) fn valid_nonce(nonce: &str) -> bool {
  valid_nonce_with_max(nonce, SCRAM_MAX_NONCE_LEN)
}

/// Whether a channel binding type name follows RFC 5802 (`1*(ALPHA / DIGIT / "." / "-")`).
pub(crate) fn valid_cb_name(name: &str) -> bool {
  !name.is_empty()
    && name
      .bytes()
      .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-')
}

/// Encodes `input` as standard base64.
pub(crate) fn base64_encode(input: impl AsRef<[u8]>) -> String {
  byte_b64::encode(input.as_ref())
}

/// Appends standard base64 encoding of `input` into `out`.
pub(crate) fn base64_encode_into(input: &[u8], out: &mut String) {
  byte_b64::append(input, out);
}

/// Decodes a base64 salt into a stack buffer and returns the valid length.
pub(crate) fn base64_decode_salt(
  input: &[u8],
  buf: &mut [u8; SCRAM_MAX_SALT_LEN],
) -> ScramResult<usize> {
  if input.is_empty() || input.len() > SCRAM_MAX_SALT_LEN.div_ceil(3) * 4 {
    return Err(ScramError::BadMessage);
  }
  let size = byte_b64::decode_slice(input, buf).map_err(|_| ScramError::Base64)?;
  if size == 0 {
    return Err(ScramError::BadMessage);
  }
  Ok(size)
}

/// Decodes a fixed-size base64 byte array.
pub(crate) fn base64_decode_array<const N: usize>(input: &[u8]) -> ScramResult<[u8; N]> {
  byte_b64::decode_array(input).map_err(|_| ScramError::Base64)
}
