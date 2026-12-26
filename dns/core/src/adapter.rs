//! Static `EngineAdapterSpi` implementation for the authoritative DNS engine.

use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantErr, TenantResult,
};
use anydb_spi_type::EngineId;

/// DNS engine adapter used by the static `EngineHub`.
#[derive(Debug, Clone, Copy, Default)]
pub struct DnsEngineAdapter;

impl EngineAdapterSpi for DnsEngineAdapter {
  const ENGINE_ID: EngineId = EngineId::DNS;
  const ENGINE_NAME: &'static str = "dns";

  fn credential_mode() -> CredentialMode {
    CredentialMode::None
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    dns_wire::normalize_name(name)
      .ok()
      .filter(|norm| !norm.is_empty())
      .map(|_| ())
      .ok_or_else(|| TenantErr::InvalidResourceName(name.into()))
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidConfig("empty dns zone config".into()));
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
