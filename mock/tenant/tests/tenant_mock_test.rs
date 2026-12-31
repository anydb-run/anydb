use anydb_mock_tenant::{
  GATE_CDC_HARD_CEILING_MS, GATE_CDC_TARGET_MS, MockEngineAdapter, MockTenantPlane, conformance,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, EngineAuthSpi, EngineHub, EngineLoginReq, LeasePlaneHost,
  LeaseRenewSpi, ProvisionReq, RetireReq, TenantDestroySpi, TenantErr, TenantGate, TenantPlaneSpi,
  TriggerCtx,
};
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, ResourceId, TenantId,
};
use hio_sync::AbortSource;
use hio_test_support::block_on;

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
  pg_only.insert(EngineId::PG).unwrap();
  pg_only.insert(EngineId::VALKEY).unwrap();
  plane
    .set_local_gate(
      parent,
      TenantGate {
        require_tls: true,
        engine_mask: pg_only,
        timeout_ceiling: Some(5_000),
        epoch: Epoch::new(4),
        ..TenantGate::default()
      },
    )
    .unwrap();

  let mut child_mask = EngineMask::EMPTY;
  child_mask.insert(EngineId::PG).unwrap();
  child_mask.insert(EngineId::S3).unwrap();
  plane
    .set_local_gate(
      child,
      TenantGate {
        timeout_ceiling: Some(8_000),
        epoch: Epoch::new(2),
        engine_mask: child_mask,
        ..TenantGate::default()
      },
    )
    .unwrap();

  let eff = plane.check_gate(child);
  assert!(eff.require_tls);
  assert_eq!(eff.timeout_ceiling, Some(5_000));
  assert_eq!(eff.epoch, Epoch::new(4));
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
  block_on(Box::pin(async {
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
    plane
      .set_credential(tenant, sys_user, 1, b"syskey")
      .unwrap();
    plane
      .grant_resource(tenant, user, bucket, read_cap)
      .unwrap();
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

    let abort = AbortSource::new();
    let tok = abort.token();

    // Non-TLS login rejected when require_tls is active.
    let plain_login = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: "appdb",
      tenant_hint: Some("acme"),
      sni_host: None,
      is_tls: false,
      default_tenant: None,
    };
    assert_eq!(
      plane.resolve_auth(&plain_login, None, &tok).await,
      Err(TenantErr::PermissionDenied)
    );

    // Injected auth fault fires once.
    let tls_login = EngineLoginReq {
      is_tls: true,
      sni_host: Some("acme.anydb.local"),
      tenant_hint: None,
      ..plain_login
    };
    plane.fail_next_auth();
    assert!(matches!(
      plane.resolve_auth(&tls_login, None, &tok).await,
      Err(TenantErr::Backend(_))
    ));

    let lookup = plane.resolve_auth(&tls_login, None, &tok).await.unwrap();
    assert_eq!(
      lookup.credential.as_ref().map(|c| c.bytes.as_slice()),
      Some(b"secret".as_slice())
    );
    let session = AuthSession {
      tenant_id: lookup.identity.tenant_id,
      principal_id: lookup.identity.principal_id,
      engine_id: lookup.identity.engine_id,
      cap_mask: read_cap,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    assert!(
      plane
        .authorize(&session, bucket, read_cap, None, &tok)
        .await
        .unwrap()
    );
    assert!(
      !plane
        .authorize(&session, bucket, write_cap, None, &tok)
        .await
        .unwrap()
    );

    let empty_cap_user = pid(22);
    plane
      .add_principal(tenant, empty_cap_user, "bob_empty", CapMask::EMPTY, false)
      .unwrap();
    plane
      .set_credential(tenant, empty_cap_user, 1, b"pw")
      .unwrap();
    plane
      .grant_resource(tenant, empty_cap_user, bucket, read_cap)
      .unwrap();
    let grant_only_lookup = plane
      .resolve_auth(
        &EngineLoginReq {
          principal_name: "bob_empty",
          ..tls_login
        },
        None,
        &tok,
      )
      .await
      .unwrap();
    let grant_only_session = AuthSession {
      tenant_id: grant_only_lookup.identity.tenant_id,
      principal_id: grant_only_lookup.identity.principal_id,
      engine_id: grant_only_lookup.identity.engine_id,
      cap_mask: CapMask::EMPTY,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    conformance::verify_authorize_intersection(
      &plane,
      &session,
      &grant_only_session,
      bucket,
      rid(31),
      read_cap,
    )
    .await
    .unwrap();

    // System principal bypasses grant lookup.
    let sys_lookup = plane
      .resolve_auth(
        &EngineLoginReq {
          principal_name: "sys",
          ..tls_login
        },
        None,
        &tok,
      )
      .await
      .unwrap();
    let sys_session = AuthSession {
      tenant_id: sys_lookup.identity.tenant_id,
      principal_id: sys_lookup.identity.principal_id,
      engine_id: sys_lookup.identity.engine_id,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: sys_lookup.identity.is_system,
    };
    assert!(
      plane
        .authorize(&sys_session, rid(999), write_cap, None, &tok)
        .await
        .unwrap()
    );

    // EngineAuthSpi resolution via user@tenant syntax.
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
  }));
}

#[test]
fn lease_expiry_grace_and_abort() {
  block_on(Box::pin(async {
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

    let abort = AbortSource::new();
    let tok = abort.token();
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      tenant_hint: Some("beta"),
      sni_host: None,
      principal_name: "bob",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };
    let lookup = plane.resolve_auth(&req, None, &tok).await.unwrap();
    let lease = plane.acquire_conn_lease(&lookup, None, &tok).await.unwrap();
    assert_eq!(
      plane.acquire_conn_lease(&lookup, None, &tok).await,
      Err(TenantErr::QuotaExceeded)
    );

    plane.advance_ms(600);
    assert_eq!(plane.renew_li(None, &tok).await.unwrap(), 1);
    assert_eq!(plane.lease_cnt(), 1);

    // Deadline already elapsed returns Timeout.
    assert_eq!(
      plane.renew_li(Some(DeadlineMs(500)), &tok).await,
      Err(TenantErr::Timeout)
    );

    // Release moves slice into grace window until grace expires.
    plane.release_conn_lease(lease).await.unwrap();
    assert_eq!(plane.active_lease_cnt(), 0);
    assert_eq!(plane.grace_slice_cnt(), 1);
    assert_eq!(plane.flush_grace(None, &tok).await.unwrap(), 0);
    plane.advance_ms(500);
    assert_eq!(plane.flush_grace(None, &tok).await.unwrap(), 1);
    assert_eq!(plane.lease_cnt(), 0);

    // Expired active lease is dropped during renew_li.
    let lease2 = plane.acquire_conn_lease(&lookup, None, &tok).await.unwrap();
    plane.advance_ms(1_000);
    assert_eq!(plane.renew_li(None, &tok).await.unwrap(), 0);
    assert_eq!(
      plane.release_conn_lease(lease2).await,
      Err(TenantErr::NotFound)
    );

    conformance::verify_lease_renew(&plane).await.unwrap();
  }));
}

#[test]
fn cascade_destroy_and_engine_hub_adapters() {
  block_on(Box::pin(async {
    let plane = MockTenantPlane::new();
    let parent = tid(100);
    let child = tid(101);
    plane.add_tenant(parent, TenantId::ROOT, "parent").unwrap();
    plane.add_tenant(child, parent, "child").unwrap();

    plane.fail_next_destroy();
    assert!(matches!(
      plane.prepare_tenant_destroy(parent, None).await,
      Err(TenantErr::Backend(_))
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
    assert_eq!(
      hub.credential_mode(EngineId::PG).unwrap(),
      CredentialMode::Optional
    );
    assert_eq!(
      hub.credential_mode(EngineId::MAIL),
      Err(TenantErr::EngineNotRegistered)
    );

    hub
      .validate_resource_name(EngineId::PG, "orders_01")
      .unwrap();
    assert!(matches!(
      hub.validate_resource_name(EngineId::PG, "bad name!"),
      Err(TenantErr::InvalidResourceName(_))
    ));
    assert_eq!(hub.parse_config(EngineId::S3, b"v1").unwrap(), b"v1");
    assert!(matches!(
      hub.parse_config(EngineId::S3, &[0xff]),
      Err(TenantErr::InvalidConfig(_))
    ));
    let cred = hub.encode_credential(EngineId::PG, 1, b"ok").unwrap();
    assert_eq!(cred.kind, 1);
    assert_eq!(cred.bytes, b"ok");
    assert_eq!(
      hub.encode_credential(EngineId::PG, 1, b""),
      Err(TenantErr::InvalidCredential)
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
    assert_eq!(
      hub.provision(EngineId::S3, &prov).await,
      Err(TenantErr::Conflict)
    );

    let retire = RetireReq {
      tenant_id: parent,
      resource_id: rid(50),
      incarnation: 1,
      force: false,
    };
    hub.retire(EngineId::S3, &retire).await.unwrap();
    assert!(!s3.has_resource(parent, rid(50)));
    assert_eq!(s3.retired_li().len(), 1);
  }));
}

#[test]
fn gated_cdc_propagation_target_and_hard_ceiling_fail_closed() {
  block_on(Box::pin(async {
    let plane = MockTenantPlane::new();
    let tenant = tid(200);
    let user = pid(201);
    plane.add_tenant(tenant, TenantId::ROOT, "cdc_org").unwrap();
    plane
      .add_principal(tenant, user, "carol", CapMask::ALL, false)
      .unwrap();
    plane.set_credential(tenant, user, 1, b"pw").unwrap();

    let abort = AbortSource::new();
    let tok = abort.token();
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      tenant_hint: Some("cdc_org"),
      sni_host: None,
      principal_name: "carol",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };

    // Multiple rapid gate updates for the same tenant fold into one pending delta.
    plane
      .stage_gate_cdc(
        tenant,
        TenantGate {
          require_tls: true,
          ..TenantGate::default()
        },
      )
      .unwrap();
    plane
      .stage_gate_cdc(
        tenant,
        TenantGate {
          require_tls: false,
          timeout_ceiling: Some(250),
          ..TenantGate::default()
        },
      )
      .unwrap();
    assert_eq!(plane.pending_gate_cdc_cnt(), 1);

    // Within 49ms (below 50ms hard ceiling), gate is not stale yet.
    plane.advance_ms(GATE_CDC_HARD_CEILING_MS - 1);
    assert!(!plane.is_gate_cdc_stale());
    let lookup = plane
      .resolve_auth(&req, None, &tok)
      .await
      .expect("lookup before hard ceiling");
    assert_eq!(lookup.identity.tenant_id, tenant);
    assert_eq!(lookup.identity.principal_id, user);
    assert_eq!(lookup.identity.engine_id, EngineId::PG);

    // At 50ms hard ceiling without propagation, core fails closed.
    plane.advance_ms(1);
    assert_eq!(plane.gate_cdc_lag_ms(), GATE_CDC_HARD_CEILING_MS);
    assert!(plane.is_gate_cdc_stale());
    assert!(plane.check_gate(tenant).blocks_engine(EngineId::PG));
    assert_eq!(
      plane.resolve_auth(&req, None, &tok).await,
      Err(TenantErr::GateBlocked)
    );

    // Injected CDC failure keeps stale state; next propagate clears lag and applies folded gate.
    plane.fail_next_cdc();
    assert!(matches!(
      plane.propagate_gate_cdc(),
      Err(TenantErr::Backend(_))
    ));
    assert!(plane.is_gate_cdc_stale());

    let applied = plane.propagate_gate_cdc().unwrap();
    assert_eq!(applied, 1);
    assert!(!plane.is_gate_cdc_stale());
    assert_eq!(plane.pending_gate_cdc_cnt(), 0);
    assert_eq!(plane.check_gate(tenant).timeout_ceiling, Some(250));
    let lookup = plane
      .resolve_auth(&req, None, &tok)
      .await
      .expect("lookup after cdc propagate");
    assert_eq!(lookup.identity.tenant_id, tenant);
    assert_eq!(lookup.identity.principal_id, user);
    assert_eq!(lookup.identity.engine_id, EngineId::PG);

    // Conformance check verifies < 1ms target propagation budget and immediate block.
    let elapsed = conformance::verify_gated_cdc_propagation(
      &plane,
      tenant,
      &req,
      || {
        plane
          .stage_gate_cdc(
            tenant,
            TenantGate {
              suspended: true,
              ..TenantGate::default()
            },
          )
          .map_err(|err| err.to_string().into_boxed_str())
      },
      || {
        plane
          .propagate_gate_cdc()
          .map(|_| ())
          .map_err(|err| err.to_string().into_boxed_str())
      },
      GATE_CDC_TARGET_MS,
    )
    .await
    .unwrap();
    assert!(elapsed.as_millis() <= u128::from(GATE_CDC_TARGET_MS));
  }));
}

#[test]
fn auth_failure_matrix_and_cascade_destroy_conformance() {
  block_on(Box::pin(async {
    let plane = MockTenantPlane::new();
    let parent = tid(300);
    let child = tid(301);
    let grandchild = tid(302);
    let blocked_tenant = tid(303);
    let user = pid(310);
    let bucket = rid(320);
    let read_cap = CapMask::from_raw(0b001);

    plane
      .add_tenant(parent, TenantId::ROOT, "org_root")
      .unwrap();
    plane.add_tenant(child, parent, "org_child").unwrap();
    plane
      .add_tenant(grandchild, child, "org_grandchild")
      .unwrap();
    plane
      .add_tenant(blocked_tenant, TenantId::ROOT, "org_blocked")
      .unwrap();

    for (tid_item, db_id) in [
      (parent, 1),
      (child, 2),
      (grandchild, 3),
      (blocked_tenant, 4),
    ] {
      plane
        .add_principal(tid_item, user, "alice", read_cap, false)
        .unwrap();
      plane.set_credential(tid_item, user, 1, b"secret").unwrap();
      plane
        .grant_resource(tid_item, user, bucket, read_cap)
        .unwrap();
      plane
        .add_database(tid_item, EngineId::PG, DatabaseId::new(db_id), "appdb")
        .unwrap();
    }

    let abort = AbortSource::new();
    let tok = abort.token();
    let valid_login = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice@org_root",
      database_name: "appdb",
      tenant_hint: None,
      sni_host: None,
      is_tls: true,
      default_tenant: None,
    };
    let valid_lookup = plane.resolve_auth(&valid_login, None, &tok).await.unwrap();
    assert_eq!(valid_lookup.credential.as_ref().map(|c| c.kind), Some(1));
    assert_ne!(
      valid_lookup.credential.as_ref().map(|c| c.bytes.as_slice()),
      Some(b"bad-secret".as_slice())
    );
    assert_eq!(
      plane
        .resolve_auth(
          &EngineLoginReq {
            principal_name: "nobody@org_root",
            ..valid_login
          },
          None,
          &tok
        )
        .await,
      Err(TenantErr::NotFound)
    );

    // 2. Connection quota exceeded (max_conn = 2).
    plane.set_conn_limit(parent, Some(2)).unwrap();
    conformance::verify_conn_quota(&plane, &valid_lookup, 2)
      .await
      .unwrap();

    // 3. Frozen tenant, disabled engine, and gate quota exceeded.
    plane
      .set_local_gate(
        blocked_tenant,
        TenantGate {
          suspended: true,
          ..TenantGate::default()
        },
      )
      .unwrap();
    let blocked_login = EngineLoginReq {
      principal_name: "alice@org_blocked",
      ..valid_login
    };
    conformance::verify_gate_blocked_auth(
      &plane,
      blocked_tenant,
      &blocked_login,
      (None, None),
      bucket,
      read_cap,
    )
    .await
    .unwrap();

    // Disabled engine on parent leaves PG blocked while MAIL stays allowed if in mask.
    let mut mail_only = EngineMask::EMPTY;
    mail_only.insert(EngineId::MAIL).unwrap();
    plane
      .set_local_gate(
        blocked_tenant,
        TenantGate {
          suspended: false,
          engine_mask: mail_only,
          ..TenantGate::default()
        },
      )
      .unwrap();
    conformance::verify_gate_blocked_auth(
      &plane,
      blocked_tenant,
      &blocked_login,
      (None, None),
      bucket,
      read_cap,
    )
    .await
    .unwrap();

    // Gate-level quota_exceeded blocks both authentication and lease acquisition.
    plane
      .set_local_gate(
        blocked_tenant,
        TenantGate {
          quota_exceeded: true,
          ..TenantGate::default()
        },
      )
      .unwrap();
    conformance::verify_gate_blocked_auth(
      &plane,
      blocked_tenant,
      &blocked_login,
      (None, None),
      bucket,
      read_cap,
    )
    .await
    .unwrap();

    // EngineAuthSpi conformance covering valid, blocked, missing, and cancelled logins.
    let missing_login = EngineLoginReq {
      principal_name: "nobody@org_root",
      ..valid_login
    };
    conformance::verify_engine_auth(&plane, &valid_login, &blocked_login, &missing_login)
      .await
      .unwrap();

    // 4. Cascading tenant retirement freezes and reclaims child + grandchild.
    let slug = "org-grandchild";
    plane
      .mutate_tenant(TenantId::ROOT, grandchild, |meta| {
        meta.route_slug = Some(slug.to_owned());
      })
      .await
      .unwrap();
    let child_login = EngineLoginReq {
      principal_name: "alice",
      tenant_hint: Some(slug),
      ..valid_login
    };
    conformance::verify_cascade_tenant_destroy(&plane, parent, grandchild, &child_login)
      .await
      .unwrap();
    assert!(plane.is_destroyed(parent));
    assert!(plane.is_destroyed(child));
    assert!(plane.is_destroyed(grandchild));

    // Purged descendant names no longer resolve after retirement.
    let retired_name_login = EngineLoginReq {
      principal_name: "alice@org_grandchild",
      tenant_hint: None,
      ..valid_login
    };
    let retired_abort = AbortSource::new();
    assert!(matches!(
      plane
        .resolve_auth(&retired_name_login, None, &retired_abort.token())
        .await,
      Err(TenantErr::NotFound)
    ));

    let own_a = tid(400);
    let own_b = tid(401);
    let own_c = tid(402);
    plane.add_tenant(own_a, TenantId::ROOT, "own_a").unwrap();
    plane.add_tenant(own_b, TenantId::ROOT, "own_b").unwrap();
    plane.add_tenant(own_c, TenantId::ROOT, "own_c").unwrap();
    conformance::verify_tenant_destroy_ownership(&plane, own_a, own_b, own_c)
      .await
      .unwrap();
    assert!(plane.is_destroyed(own_a));
    assert!(plane.is_destroyed(own_b));
    assert!(!plane.is_destroyed(own_c));
  }));
}
