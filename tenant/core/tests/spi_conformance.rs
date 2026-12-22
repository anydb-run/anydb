//! SPI conformance checks running against a real `TenantPlane<MemKvStore>`.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_tenant::conformance::verify_tenant_auth;
use anydb_spi_tenant::{
  AuthReq, AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
  Error as SpiError, ProvisionReq, ProvisionRes, Result as SpiResult, RetireReq, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::{ResourceArgs, TenantPlane};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Debug, Clone, Copy)]
struct PgAdapter;

impl EngineAdapterSpi for PgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Required
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    if !name.is_empty()
      && name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
      Ok(())
    } else {
      Err(SpiError::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(raw: &[u8]) -> SpiResult<Vec<u8>> {
    if raw.is_empty() {
      return Err(SpiError::InvalidConfig("empty pg config".into()));
    }
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> SpiResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> SpiResult<()> {
    Ok(())
  }
}

#[test]
fn tenant_plane_passes_auth_spi_conformance() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let tenant_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", Some("acme"))
      .await
      .expect("tenant");
    let tenant_id = TenantId::new(tenant_meta.tenant_id).expect("tenant id");
    let admin = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(1).expect("admin principal"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };

    let cap = CapMask::from_raw(0b01);
    let principal = plane
      .create_principal(&admin, "alice", CapMask::EMPTY)
      .await
      .expect("principal");
    plane
      .bind_credential(&admin, principal.principal_id, EngineId::PG, 1, b"s3cr3t")
      .await
      .expect("credential");

    let hub = EngineHub::new(PgAdapter);
    let resource = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &admin,
          namespace: "main",
          engine_id: EngineId::PG,
          name: "app_db",
          config: b"cfg",
          password: Some(b"dbpass"),
        },
      )
      .await
      .expect("resource");
    plane
      .create_grant(&admin, resource.resource_id, principal.principal_id, cap)
      .await
      .expect("grant");

    let valid_req = AuthReq {
      engine_id: EngineId::PG,
      tenant_hint: None,
      route_slug: Some("acme"),
      principal_name: "alice",
      credential_kind: 1,
      credential: b"s3cr3t",
      is_tls: true,
      sni_host: None,
    };
    let bad_req = AuthReq {
      credential: b"wrong",
      ..valid_req
    };
    let resource_id = ResourceId::new(resource.resource_id).expect("resource id");

    verify_tenant_auth(&plane, &valid_req, &bad_req, resource_id, cap)
      .await
      .expect("verify_tenant_auth conformance");
  });
}
