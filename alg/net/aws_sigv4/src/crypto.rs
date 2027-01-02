pub(crate) use anydb_alg_base::crc32c::Crc32cHasher;
pub(crate) use byte_hex::{encode_hex, encode_hex_32};
pub use crypto_base::{ct_eq, hmac_sha256, sha256};
pub(crate) use crypto_base::{hmac_sha256_parts, wipe_bytes};

/// SHA-256 hex digest of an empty byte slice.
pub const EMPTY_SHA256_HEX: &str =
  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Computes the lowercase hexadecimal SHA-256 digest of `data`.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
  encode_hex(&sha256(data))
}

/// Parses a 64-character hexadecimal SHA-256 digest into 32 bytes on the stack.
#[must_use]
pub fn parse_sha256_hex(raw: &str) -> Option<[u8; 32]> {
  byte_hex::decode_hex_array::<32>(raw.as_bytes())
}

/// Derives the AWS SigV4 signing key `HMAC(HMAC(HMAC(HMAC("AWS4" + secret, date), region), service), "aws4_request")`.
#[must_use]
pub fn derive_signing_key(secret: &[u8], date: &str, region: &str, service: &str) -> [u8; 32] {
  let mut k_secret = Vec::with_capacity(4 + secret.len());
  k_secret.extend_from_slice(b"AWS4");
  k_secret.extend_from_slice(secret);
  let mut k_date = hmac_sha256(&k_secret, date.as_bytes());
  wipe_bytes(&mut k_secret);
  let mut k_region = hmac_sha256(&k_date, region.as_bytes());
  wipe_bytes(&mut k_date);
  let mut k_service = hmac_sha256(&k_region, service.as_bytes());
  wipe_bytes(&mut k_region);
  let k_signing = hmac_sha256(&k_service, b"aws4_request");
  wipe_bytes(&mut k_service);
  k_signing
}
