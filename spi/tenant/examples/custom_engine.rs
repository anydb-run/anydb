use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, Error, ProvisionReq,
  ProvisionRes, RetireReq,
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

  fn validate_resource_name(name: &str) -> anydb_spi_tenant::Result<()> {
    if name.bytes().all(|byte| byte.is_ascii_lowercase()) {
      Ok(())
    } else {
      Err(Error::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> anydb_spi_tenant::Result<Vec<u8>> {
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> anydb_spi_tenant::Result<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> anydb_spi_tenant::Result<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: ResourceId::new(req.name.len() as u64).expect("non-zero"),
      incarnation: 1,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> anydb_spi_tenant::Result<()> {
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
    Err(Error::EngineNotRegistered)
  ));
}
