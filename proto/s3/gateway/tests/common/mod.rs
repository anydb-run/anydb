//! Shared helpers for S3 gateway integration tests.

pub mod http;
use anydb_mock_kv::MemKvStore;
use anydb_s3_gateway::provision_s3_credential;
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
pub use http::*;

pub async fn setup_tenant_owner(
  plane: &TenantPlane<MemKvStore>,
  name: &str,
  slug: &str,
  secret: &[u8],
) -> (TenantId, AuthSession, String, Vec<u8>) {
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(slug))
    .await
    .expect("create tenant");
  let tid = TenantId::new(meta.tenant_id).expect("tid");
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let p = plane
    .create_principal(&admin, &format!("{name}-owner"), CapMask::ALL)
    .await
    .expect("create principal");
  let (ak, _) = provision_s3_credential(plane, &admin, p.principal_id, secret)
    .await
    .expect("provision s3 cred");
  let owner_session = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(p.principal_id).expect("owner pid"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  (tid, owner_session, ak, secret.to_vec())
}
