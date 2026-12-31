//! Static `EngineAdapterSpi` implementation for the mail engine.

use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantErr, TenantResult,
};
use anydb_spi_type::EngineId;

use crate::domain::normalize_domain;

/// Mail engine adapter used by the static `EngineHub`.
#[derive(Debug, Clone, Copy, Default)]
pub struct MailEngineAdapter;

impl EngineAdapterSpi for MailEngineAdapter {
  const ENGINE_ID: EngineId = EngineId::MAIL;
  const ENGINE_NAME: &'static str = "mail";

  fn credential_mode() -> CredentialMode {
    CredentialMode::None
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    normalize_domain(name)
      .map(|_| ())
      .map_err(|_| TenantErr::InvalidResourceName(name.into()))
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidConfig("empty mail domain config".into()));
    }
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

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}
