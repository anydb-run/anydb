//! Lightweight S3 bucket control-plane adapter and cleanup key contract (`GV1_23`).

use core::net::Ipv4Addr;

use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantErr, TenantResult,
};
use anydb_spi_type::{EngineId, ResourceId};

/// Top-level KV object metadata domain prefix (`b'o'`).
pub const S3_OBJ_PREFIX: u8 = b'o';
/// Gateway KV `b'o'` subdomain for post-commit idempotent cleanup markers.
pub const S3_OBJ_CLEANUP_PENDING: u8 = 0x38;
/// Subdomain item tag marking a retired bucket awaiting background cleanup.
pub const S3_CLEANUP_KIND_BUCKET: u8 = 1;

/// Validates an S3 bucket name (`3..=63` lowercase alphanumeric, `-`, `.`, no `..`, not IPv4).
#[must_use]
pub fn is_valid_s3_bucket_name(bucket: &str) -> bool {
  let bytes = bucket.as_bytes();
  if bytes.len() < 3 || bytes.len() > 63 {
    return false;
  }
  let valid_edge = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
  if !valid_edge(bytes[0]) || !valid_edge(bytes[bytes.len() - 1]) {
    return false;
  }
  if bytes
    .iter()
    .any(|&b| !(b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.'))
  {
    return false;
  }
  if bucket.contains("..") || bucket.contains(".-") || bucket.contains("-.") {
    return false;
  }
  if bucket.parse::<Ipv4Addr>().is_ok() {
    return false;
  }
  true
}

/// Encodes post-retire idempotent bucket cleanup marker `(bucket_id)` under `b'o'`.
#[must_use]
pub fn s3_cleanup_bucket_key(bucket_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(11);
  key.push(S3_OBJ_PREFIX);
  key.push(S3_OBJ_CLEANUP_PENDING);
  key.push(S3_CLEANUP_KIND_BUCKET);
  key.extend_from_slice(&bucket_id.to_be_bytes());
  key
}

/// `EngineAdapterSpi` for `EngineId::S3` shared by gateways and storage-only KV nodes.
#[derive(Debug, Clone, Copy, Default)]
pub struct S3BucketAdapter;

impl EngineAdapterSpi for S3BucketAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if !is_valid_s3_bucket_name(name) {
      return Err(TenantErr::InvalidResourceName(Box::from(name)));
    }
    Ok(())
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  fn retirement_key(resource_id: ResourceId) -> Option<Vec<u8>> {
    Some(s3_cleanup_bucket_key(resource_id.get()))
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}
