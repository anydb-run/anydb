use std::{future::Future, rc::Rc, time::Duration};

use anydb_mock_tenant::{MockEngineAdapter, MockTenantPlane, conformance};
use anydb_spi_tenant::{
  AuthReq, CapMask, CredentialMode, EngineAuthSpi, EngineHub, EngineLoginReq, Error,
  LeasePlaneHost, LeaseRenewSpi, ProvisionReq, RetireReq, TenantAuthSpi, TenantDestroySpi,
  TenantGate, UsageSinkSpi,
};
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use hio_exec::Executor;
use hio_sync::AbortSource;
use hio_trait::{IoDriver, IoResult, RemoteWake};

#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

struct NoopDriver;

impl IoDriver for NoopDriver {
  type Wake = NoopWake;

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    Ok(0)
  }

  fn local_wake(&self) -> Self::Wake {
    NoopWake
  }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(NoopDriver));
  exec.block_on(fut)
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant id")
}

fn pid(raw: u64) -> PrincipalId {
  PrincipalId::new(raw).expect("non-zero principal id")
}

fn rid(raw: u64) -> ResourceId {
  ResourceId::new(raw).expect("non-zero resource id")
}

#[test]
fn hierarchy_gate_meet_and_clock_controls() {
  let plane = MockTenantPlane::new();
  assert_eq!(plane.now_ms(), 0);
  assert_eq!(plane.advance_ms(250), 250);
  plane.set_ms(1_000);
  assert_eq!(plane.now_ms(), 1_000);

  let parent = tid(2);
  let child = tid(3);
  let parent_path = plane.add_tenant(parent, TenantId::ROOT, "org_a").unwrap();
  let child_path = plane.add_tenant(child, parent, "team_1").unwrap();
  assert_eq!(parent_path.depth(), 2);
  assert_eq!(child_path.depth(), 3);
  assert_eq!(child_path.parent_id(), Some(parent));
  assert_eq!(plane.ancestor_path(child), Some(child_path));

  let mut pg_only = EngineMask::EMPTY;
  pg_only.insert(EngineId::PG);
  pg_only.insert(EngineId::VALKEY);
  plane
    .set_local_gate(
      parent,
      TenantGate {
        require_tls: true,
        engine_mask: pg_only,
        timeout_ceiling: 5_000,
        epoch: 4,
        ..TenantGate::default()
      },
    )
    .unwrap();

  let mut child_mask = EngineMask::EMPTY;
  child_mask.insert(EngineId::PG);
  child_mask.insert(EngineId::S3);
  plane
    .set_local_gate(
      child,
      TenantGate {
        timeout_ceiling: 8_000,
        epoch: 2,
        engine_mask: child_mask,
        ..TenantGate::default()
      },
    )
    .unwrap();

  let eff = plane.check_gate(child);
  assert!(eff.require_tls);
  assert_eq!(eff.timeout_ceiling, 5_000);
  assert_eq!(eff.epoch, 4);
  assert!(!eff.blocks_engine(EngineId::PG));
  assert!(eff.blocks_engine(EngineId::VALKEY));
  assert!(eff.blocks_engine(EngineId::S3));

  // Parent freeze and quota exceeded propagate down to descendants.
  plane
    .set_local_gate(
      parent,
      TenantGate {
        suspended: true,
        quota_exceeded: true,
        ..TenantGate::default()
      },
    )
    .unwrap();
  let frozen = plane.check_gate(child);
  assert!(frozen.suspended);
  assert!(frozen.quota_exceeded);
  assert!(frozen.blocks_engine(EngineId::PG));

  // Unknown tenants fail closed.
  assert!(plane.check_gate(tid(999)).blocks_engine(EngineId::PG));
}

#[test]
fn tenant_auth_engine_auth_and_fault_injection() {
  block_on(async {
    let plane = MockTenantPlane::new();
    let tenant = tid(10);
    let user = pid(20);
    let sys_user = pid(21);
    let bucket = rid(30);
    let read_cap = CapMask::from_raw(0b001);
    let write_cap = CapMask::from_raw(0b010);

    plane.add_tenant(tenant, TenantId::ROOT, "acme").unwrap();
    plane
      .add_principal(tenant, user, "alice", read_cap, false)
      .unwrap();
    plane
      .add_principal(tenant, sys_user, "sys", CapMask::ALL, true)
      .unwrap();
    plane.set_credential(tenant, user, 1, b"secret").unwrap();
    plane.set_credential(tenant, sys_user, 1, b"syskey").unwrap();
    plane.grant_resource(tenant, user, bucket, read_cap).unwrap();
    plane
      .add_database(tenant, EngineId::PG, DatabaseId::new(7), "appdb")
      .unwrap();
    plane
      .set_local_gate(
        tenant,
        TenantGate {
          require_tls: true,
          ..TenantGate::default()
        },
      )
      .unwrap();

    // Non-TLS login rejected when require_tls is active.
    let plain_req = AuthReq {
      engine_id: EngineId::PG,
      tenant_hint: Some(tenant),
      route_slug: None,
      principal_name: "alice",
      credential_kind: 1,
      credential: b"secret",
      is_tls: false,
      sni_host: None,
    };
    assert_eq!(plane.authenticate(&plain_req).await, Err(Error::PermissionDenied));

    // Injected auth fault fires once.
    let tls_req = AuthReq {
      is_tls: true,
      sni_host: Some("acme.anydb.local"),
      tenant_hint: None,
      ..plain_req
    };
    plane.fail_next_auth();
    assert!(matches!(plane.authenticate(&tls_req).await, Err(Error::Backend(_))));

    let session = plane.authenticate(&tls_req).await.unwrap().unwrap();
    assert!(plane.authorize(&session, bucket, read_cap).await.unwrap());
    assert!(!plane.authorize(&session, bucket, write_cap).await.unwrap());

    // System principal bypasses grant lookup.
    let sys_req = AuthReq {
      engine_id: EngineId::PG,
      tenant_hint: Some(tenant),
      route_slug: None,
      principal_name: "sys",
      credential_kind: 1,
      credential: b"syskey",
      is_tls: true,
      sni_host: None,
    };
    let sys_session = plane.authenticate(&sys_req).await.unwrap().unwrap();
    assert!(plane.authorize(&sys_session, rid(999), write_cap).await.unwrap());

    // EngineAuthSpi resolution via user@tenant syntax.
    let abort = AbortSource::new();
    let tok = abort.token();
    let login = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice@acme",
      database_name: "appdb",
      tenant_hint: None,
      sni_host: None,
      is_tls: true,
      default_tenant: None,
    };
    let lookup = plane.resolve_auth(&login, None, &tok).await.unwrap();
    assert_eq!(lookup.identity.tenant_id, tenant);
    assert_eq!(lookup.identity.db_id, DatabaseId::new(7));
    assert!(lookup.identity.require_tls);
    let lease = plane.acquire_conn_lease(&lookup, None, &tok).await.unwrap();
    assert_eq!(plane.lease_plane().lease_cnt(), 1);
    plane.release_conn_lease(lease).await.unwrap();
    assert_eq!(plane.lease_plane().lease_cnt(), 0);

    // Conformance check on valid vs bad credentials.
    let bad_req = AuthReq {
      credential: b"wrong",
      ..tls_req
    };
    conformance::verify_tenant_auth(&plane, &tls_req, &bad_req, bucket, read_cap)
      .await
      .unwrap();
  });
}

#[test]
fn lease_expiry_grace_abort_and_usage_sink() {
  block_on(async {
    let plane = MockTenantPlane::new();
    let tenant = tid(5);
    let user = pid(6);
    plane.add_tenant(tenant, TenantId::ROOT, "beta").unwrap();
    plane
      .add_principal(tenant, user, "bob", CapMask::ALL, false)
      .unwrap();
    plane.set_credential(tenant, user, 1, b"pw").unwrap();
    plane.set_conn_limit(tenant, Some(1)).unwrap();
    plane.set_lease_ttl_ms(1_000);
    plane.set_grace_ms(500);

    let req = AuthReq {
      engine_id: EngineId::PG,
      tenant_hint: Some(tenant),
      route_slug: None,
      principal_name: "bob",
      credential_kind: 1,
      credential: b"pw",
      is_tls: true,
      sni_host: None,
    };
    let session = plane.authenticate(&req).await.unwrap().unwrap();
    let lease = plane.acquire_lease(&session).await.unwrap();
    assert_eq!(plane.acquire_lease(&session).await, Err(Error::QuotaExceeded));

    let abort = AbortSource::new();
    let tok = abort.token();
    plane.advance_ms(600);
    assert_eq!(plane.renew_li(None, &tok).await.unwrap(), 1);
    assert_eq!(plane.lease_cnt(), 1);

    // Deadline already elapsed returns Timeout.
    assert_eq!(
      plane.renew_li(Some(DeadlineMs(500)), &tok).await,
      Err(Error::Timeout)
    );

    // Release moves slice into grace window until grace expires.
    plane.release_lease(lease).await.unwrap();
    assert_eq!(plane.active_lease_cnt(), 0);
    assert_eq!(plane.grace_slice_cnt(), 1);
    assert_eq!(plane.flush_grace(None, &tok).await.unwrap(), 0);
    plane.advance_ms(500);
    assert_eq!(plane.flush_grace(None, &tok).await.unwrap(), 1);
    assert_eq!(plane.lease_cnt(), 0);

    // Expired active lease is dropped during renew_li.
    let lease2 = plane.acquire_lease(&session).await.unwrap();
    plane.advance_ms(1_000);
    assert_eq!(plane.renew_li(None, &tok).await.unwrap(), 0);
    assert_eq!(plane.release_lease(lease2).await, Err(Error::NotFound));

    // UsageSinkSpi counter + fault injection.
    plane.record_usage(42);
    plane.fail_next_flush();
    assert!(matches!(plane.flush().await, Err(Error::Backend(_))));
    assert_eq!(plane.flush_cnt(), 0);
    assert_eq!(plane.pending_delta_cnt(), 42);
    plane.flush().await.unwrap();
    assert_eq!(plane.flush_cnt(), 1);
    assert_eq!(plane.pending_delta_cnt(), 0);

    conformance::verify_lease_renew(&plane).await.unwrap();
    conformance::verify_usage_sink(&plane).await.unwrap();
  });
}

#[test]
fn cascade_destroy_and_engine_hub_adapters() {
  block_on(async {
    let plane = MockTenantPlane::new();
    let parent = tid(100);
    let child = tid(101);
    plane.add_tenant(parent, TenantId::ROOT, "parent").unwrap();
    plane.add_tenant(child, parent, "child").unwrap();

    plane.fail_next_destroy();
    assert!(matches!(
      plane.prepare_tenant_destroy(parent, None).await,
      Err(Error::Backend(_))
    ));

    conformance::verify_tenant_destroy(&plane, parent)
      .await
      .unwrap();
    assert!(plane.is_destroyed(parent));
    assert!(plane.is_destroyed(child));
    assert!(plane.check_gate(child).blocks_engine(EngineId::PG));

    // EngineHub routing over multiple MockEngineAdapter instances.
    let pg = MockEngineAdapter::<0>::new();
    let s3 = MockEngineAdapter::<4>::new();
    let hub = EngineHub::new(pg.clone()).with(s3.clone());
    assert!(hub.is_registered(EngineId::PG));
    assert!(hub.is_registered(EngineId::S3));
    assert!(!hub.is_registered(EngineId::MAIL));
    assert_eq!(hub.credential_mode(EngineId::PG).unwrap(), CredentialMode::Optional);
    assert_eq!(hub.credential_mode(EngineId::MAIL), Err(Error::EngineNotRegistered));

    hub.validate_resource_name(EngineId::PG, "orders_01").unwrap();
    assert!(matches!(
      hub.validate_resource_name(EngineId::PG, "bad name!"),
      Err(Error::InvalidResourceName(_))
    ));
    assert_eq!(hub.parse_config(EngineId::S3, b"v1").unwrap(), b"v1");
    assert!(matches!(
      hub.parse_config(EngineId::S3, &[0xff]),
      Err(Error::InvalidConfig(_))
    ));
    assert!(hub.encode_credential(EngineId::PG, 1, b"ok").is_ok());
    assert_eq!(
      hub.encode_credential(EngineId::PG, 1, b""),
      Err(Error::InvalidCredential)
    );

    let prov = ProvisionReq {
      tenant_id: parent,
      resource_id: rid(50),
      incarnation: 1,
      namespace: "main",
      name: "bucket-a",
      config: b"cfg",
      password: None,
      caller_principal: pid(1),
    };
    let res = hub.provision(EngineId::S3, &prov).await.unwrap();
    assert_eq!(res.resource_id, rid(50));
    assert!(s3.has_resource(parent, rid(50)));
    assert_eq!(s3.provisioned_cnt(), 1);
    assert_eq!(hub.provision(EngineId::S3, &prov).await, Err(Error::Conflict));

    let retire = RetireReq {
      tenant_id: parent,
      resource_id: rid(50),
      incarnation: 1,
      force: false,
    };
    hub.retire(EngineId::S3, &retire).await.unwrap();
    assert!(!s3.has_resource(parent, rid(50)));
    assert_eq!(s3.retired_li().len(), 1);
  });
}
