use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq, ProvisionRes,
  RetireReq, TenantErr, TenantResult,
};
use anydb_spi_type::{EngineId, ResourceId};

#[derive(Debug, Clone, Copy)]
struct CustomEngine;

impl EngineAdapterSpi for CustomEngine {
  const ENGINE_ID: EngineId = EngineId::new(42);
  const ENGINE_NAME: &'static str = "custom";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Required
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if name.bytes().all(|byte| byte.is_ascii_lowercase()) {
      Ok(())
    } else {
      Err(TenantErr::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: ResourceId::new(req.name.len() as u64).expect("non-zero"),
      incarnation: 1,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

fn main() {
  let hub = EngineHub::new(CustomEngine);
  assert!(hub.is_registered(EngineId::new(42)));
  assert!(
    hub
      .validate_resource_name(EngineId::new(42), "bucket")
      .is_ok()
  );
  assert!(
    hub
      .validate_resource_name(EngineId::new(42), "Bad")
      .is_err()
  );
  assert!(matches!(
    hub.credential_mode(EngineId::new(43)),
    Err(TenantErr::EngineNotRegistered)
  ));
}
