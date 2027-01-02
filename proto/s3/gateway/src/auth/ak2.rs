//! Self-routing `AK2` S3 access key codec supporting full 64-bit credential ids (`FD2_22`).

use anydb_base::crypto::ct_eq;
use anydb_spi_type::TenantId;
use byte_hex::decode_hex_array;
use sha2::{Digest, Sha256};

const AK2_PREFIX: &str = "AK2";
const AK2_VERSION: u8 = 2;
const AK2_TAG_LEN: usize = 7;
const AK2_RAW_LEN: usize = 1 + 8 + 8 + AK2_TAG_LEN;
const AK2_DOMAIN: &[u8] = b"anydb-s3-ak2-v1";

/// Decoded self-routing `AK2` S3 access key identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct S3AccessKeyId {
  tenant_id: TenantId,
  cred_id: u64,
}

impl S3AccessKeyId {
  /// Returns the embedded owning tenant identifier.
  #[must_use]
  pub const fn tenant_id(&self) -> Option<TenantId> {
    Some(self.tenant_id)
  }

  /// Returns the full 64-bit credential sequence identifier.
  #[must_use]
  pub const fn credential_id(&self) -> u64 {
    self.cred_id
  }
}

fn ak2_tag(payload: &[u8; 17]) -> [u8; AK2_TAG_LEN] {
  let mut h = Sha256::new();
  h.update(AK2_DOMAIN);
  h.update(payload);
  let digest = h.finalize();
  let mut tag = [0_u8; AK2_TAG_LEN];
  tag.copy_from_slice(&digest[..AK2_TAG_LEN]);
  tag
}

/// Encodes a self-routing `AK2` S3 Access Key ID embedding `tenant_id` and full 64-bit `cred_id`.
#[must_use]
pub fn encode_s3_access_key_u64(tenant_id: TenantId, cred_id: u64) -> String {
  let mut payload = [0_u8; 17];
  payload[0] = AK2_VERSION;
  payload[1..9].copy_from_slice(&tenant_id.get().to_be_bytes());
  payload[9..17].copy_from_slice(&cred_id.to_be_bytes());
  let tag = ak2_tag(&payload);

  const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
  let mut out = String::with_capacity(AK2_PREFIX.len() + AK2_RAW_LEN * 2);
  out.push_str(AK2_PREFIX);
  for &b in payload.iter().chain(tag.iter()) {
    out.push(HEX_UPPER[usize::from(b >> 4)] as char);
    out.push(HEX_UPPER[usize::from(b & 0x0f)] as char);
  }
  out
}

/// Encodes a self-routing `AK2` S3 Access Key ID from a 32-bit sequence id.
#[must_use]
pub fn encode_s3_access_key(tenant_id: TenantId, seq: u32) -> String {
  encode_s3_access_key_u64(tenant_id, u64::from(seq))
}

/// Decodes and integrity-verifies a self-routing `AK2` S3 Access Key ID (`AK2<48hex>`).
#[must_use]
pub fn decode_s3_access_key(raw: &str) -> Option<S3AccessKeyId> {
  let hex_part = raw
    .strip_prefix("AK2")
    .or_else(|| raw.strip_prefix("ak2"))?;
  if hex_part.len() != AK2_RAW_LEN * 2 {
    return None;
  }
  let bytes = decode_hex_array::<AK2_RAW_LEN>(hex_part.as_bytes())?;
  if bytes[0] != AK2_VERSION {
    return None;
  }
  let mut payload = [0_u8; 17];
  payload.copy_from_slice(&bytes[..17]);
  let expected_tag = ak2_tag(&payload);
  if !ct_eq(&bytes[17..], &expected_tag) {
    return None;
  }
  let mut tid_buf = [0_u8; 8];
  tid_buf.copy_from_slice(&bytes[1..9]);
  let tenant_id = TenantId::new(u64::from_be_bytes(tid_buf))?;
  let mut cred_buf = [0_u8; 8];
  cred_buf.copy_from_slice(&bytes[9..17]);
  let cred_id = u64::from_be_bytes(cred_buf);
  Some(S3AccessKeyId { tenant_id, cred_id })
}
