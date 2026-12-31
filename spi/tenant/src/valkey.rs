//! Valkey provisioning and effective data-plane access.
use anydb_spi_type::{CredentialId, EngineId, PrincipalId, ResourceId};

use crate::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantErr, TenantResult,
};

pub const VALKEY_READ: u64 = 1;
pub const VALKEY_WRITE: u64 = 2;
pub const VALKEY_SCRIPT: u64 = 4;
pub const VALKEY_ALL: u64 = VALKEY_READ | VALKEY_WRITE | VALKEY_SCRIPT;

/// Operations accepted by the cooperative PG control plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValkeyOp {
  Enable,
  AclSet {
    principal: PrincipalId,
    db: u64,
    prefix: Vec<u8>,
    mask: u64,
  },
  AclRm(PrincipalId),
  ReplicaSet {
    host: String,
    port: u16,
    /// Optional tenant credential used only by the upstream replication handshake.
    credential_id: Option<CredentialId>,
  },
  ReplicaRm,
}

/// A resource grant can only narrow a token's scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyBinding {
  pub resource: ResourceId,
  pub db: u64,
  pub prefix: Vec<u8>,
  pub mask: u64,
  pub upstream: Option<(String, u16)>,
}

/// A single named service per tenant uses the shared resource directory.
#[derive(Debug, Clone, Copy, Default)]
pub struct ValkeyAdapter;

impl EngineAdapterSpi for ValkeyAdapter {
  const ENGINE_ID: EngineId = EngineId::VALKEY;
  const ENGINE_NAME: &'static str = "valkey";
  fn credential_mode() -> CredentialMode {
    CredentialMode::None
  }
  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if name != "default" {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    Ok(())
  }
  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if !bytes.is_empty() {
      return Err(TenantErr::InvalidConfig(
        "unexpected valkey configuration".into(),
      ));
    }
    Ok(Vec::new())
  }
  fn encode_credential(_: u8, _: &[u8]) -> TenantResult<CredentialPayload> {
    Err(TenantErr::InvalidCredential)
  }
  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }
  async fn retire(&self, _: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}
