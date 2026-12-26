//! SPI conformance checks running against a real `TenantPlane<MemKvStore>`.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_tenant::conformance::{
  verify_authorize_intersection, verify_cascade_tenant_destroy, verify_engine_auth,
  verify_gate_blocked_auth, verify_lease_renew, verify_tenant_destroy,
  verify_tenant_destroy_ownership,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineAuthSpi,
  EngineHub, EngineLoginReq, EventInput, EventScope, LeaseRenewSpi, ProvisionReq, ProvisionRes,
  RetireReq, TenantDestroySpi, TenantErr, TenantResult, TriggerCtx,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::{ResourceArgs, RuleArgs, TenantPlane};
use hio_sync::AbortSource;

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

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if !name.is_empty()
      && name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
      Ok(())
    } else {
      Err(TenantErr::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(raw: &[u8]) -> TenantResult<Vec<u8>> {
    if raw.is_empty() {
      return Err(TenantErr::InvalidConfig("empty pg config".into()));
    }
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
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
      .create_principal(&admin, "alice", cap)
      .await
      .expect("principal");
    plane
      .bind_credential(&admin, principal.principal_id, EngineId::PG, 1, b"s3cr3t")
      .await
      .expect("credential");
    plane
      .bind_credential(&admin, principal.principal_id, EngineId::S3, 1, b"s3key")
      .await
      .expect("s3 credential");

    let grant_only_principal = plane
      .create_principal(&admin, "grant_only", CapMask::EMPTY)
      .await
      .expect("grant_only");
    plane
      .bind_credential(
        &admin,
        grant_only_principal.principal_id,
        EngineId::PG,
        1,
        b"pw",
      )
      .await
      .expect("grant_only cred");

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
    let ungranted_resource = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &admin,
          namespace: "main",
          engine_id: EngineId::PG,
          name: "other_db",
          config: b"cfg",
          password: Some(b"dbpass2"),
        },
      )
      .await
      .expect("ungranted resource");
    plane
      .create_grant(&admin, resource.resource_id, principal.principal_id, cap)
      .await
      .expect("grant");
    plane
      .create_grant(
        &admin,
        resource.resource_id,
        grant_only_principal.principal_id,
        cap,
      )
      .await
      .expect("grant_only grant");

    let abort = AbortSource::new();
    let tok = abort.token();
    let valid_req = EngineLoginReq {
      engine_id: EngineId::PG,
      tenant_hint: Some("acme"),
      sni_host: None,
      principal_name: "alice",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };
    let resource_id = ResourceId::new(resource.resource_id).expect("resource id");
    let ungranted_id = ResourceId::new(ungranted_resource.resource_id).expect("ungranted id");

    let lookup = plane
      .resolve_auth(&valid_req, None, &tok)
      .await
      .expect("resolve valid");
    assert_eq!(lookup.tenant.tenant_id, tenant_id.get());
    assert!(lookup.cred_li.iter().any(|c| c.secret == b"s3cr3t"));
    assert!(!lookup.cred_li.iter().any(|c| c.secret == b"wrong"));
    assert_eq!(
      plane
        .resolve_auth(
          &EngineLoginReq {
            principal_name: "nobody@acme",
            ..valid_req
          },
          None,
          &tok
        )
        .await,
      Err(TenantErr::NotFound)
    );

    let both_session = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(principal.principal_id).expect("pid"),
      engine_id: EngineId::PG,
      cap_mask: cap,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let grant_only_session = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(grant_only_principal.principal_id).expect("pid"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::EMPTY,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    verify_authorize_intersection(
      &plane,
      &both_session,
      &grant_only_session,
      resource_id,
      ungranted_id,
      cap,
    )
    .await
    .expect("verify_authorize_intersection conformance");

    // SNI precedence > tenant_hint and require_tls error code alignment.
    let sni_req = EngineLoginReq {
      tenant_hint: Some("nonexistent"),
      sni_host: Some("acme.anydb.local"),
      ..valid_req
    };
    let sni_lookup = plane
      .resolve_auth(&sni_req, None, &tok)
      .await
      .expect("sni auth");
    assert_eq!(sni_lookup.tenant.tenant_id, tenant_id.get());
    assert_eq!(
      sni_lookup.principal.principal_id,
      both_session.principal_id.get()
    );
    plane
      .mutate_tenant(TenantId::ROOT, tenant_id, |meta| meta.require_tls = true)
      .await
      .expect("require_tls");
    assert_eq!(
      plane
        .resolve_auth(
          &EngineLoginReq {
            is_tls: false,
            ..valid_req
          },
          None,
          &tok
        )
        .await,
      Err(TenantErr::PermissionDenied)
    );
    plane
      .mutate_tenant(TenantId::ROOT, tenant_id, |meta| meta.require_tls = false)
      .await
      .expect("clear require_tls");
  });
}

#[test]
fn tenant_plane_passes_engine_auth_lease_destroy_and_event_conformance() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let active_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", Some("acme"))
      .await
      .expect("acme");
    let active_tid = TenantId::new(active_meta.tenant_id).expect("active tid");
    let blocked_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "frozen", Some("frozen"))
      .await
      .expect("frozen");
    let blocked_tid = TenantId::new(blocked_meta.tenant_id).expect("blocked tid");
    plane
      .set_suspended(TenantId::ROOT, blocked_tid, true)
      .await
      .expect("suspend");

    let admin_active = AuthSession {
      tenant_id: active_tid,
      principal_id: PrincipalId::new(1).expect("admin"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let alice = plane
      .create_principal(&admin_active, "alice", CapMask::ALL)
      .await
      .expect("alice");
    plane
      .bind_credential(&admin_active, alice.principal_id, EngineId::S3, 1, b"s3key")
      .await
      .expect("s3 cred");

    let hub = EngineHub::new(PgAdapter);
    let res = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &admin_active,
          namespace: "ns",
          engine_id: EngineId::PG,
          name: "db1",
          config: b"cfg",
          password: Some(b"db1pass"),
        },
      )
      .await
      .expect("res");
    plane
      .create_grant(
        &admin_active,
        res.resource_id,
        alice.principal_id,
        CapMask::ALL,
      )
      .await
      .expect("grant");
    let rid = ResourceId::new(res.resource_id).expect("rid");

    let blocked_admin = AuthSession {
      tenant_id: blocked_tid,
      principal_id: PrincipalId::new(1).expect("admin"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let blocked_session = AuthSession {
      tenant_id: blocked_tid,
      principal_id: PrincipalId::new(1).expect("admin"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let _ = blocked_admin;
    verify_gate_blocked_auth(
      &plane,
      blocked_tid,
      &EngineLoginReq {
        engine_id: EngineId::S3,
        tenant_hint: Some("frozen"),
        sni_host: None,
        principal_name: "alice",
        database_name: "",
        is_tls: true,
        default_tenant: None,
      },
      (None, Some(&blocked_session)),
      rid,
      CapMask::from_raw(0b01),
    )
    .await
    .expect("verify_gate_blocked_auth conformance");

    let valid_login = EngineLoginReq {
      engine_id: EngineId::S3,
      principal_name: "alice@acme",
      database_name: "bucket",
      tenant_hint: None,
      sni_host: None,
      is_tls: true,
      default_tenant: None,
    };
    let blocked_login = EngineLoginReq {
      principal_name: "alice@frozen",
      ..valid_login
    };
    let missing_login = EngineLoginReq {
      principal_name: "nobody@acme",
      ..valid_login
    };
    verify_engine_auth(&plane, &valid_login, &blocked_login, &missing_login)
      .await
      .expect("verify_engine_auth conformance");

    // Deadline expiration check on resolve_auth & acquire_conn_lease.
    plane.set_lease_clock_ms(Some(1_000));
    let abort = AbortSource::new();
    let tok = abort.token();
    let expired = Some(DeadlineMs::new(500));
    assert_eq!(
      <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::resolve_auth(
        &plane,
        &valid_login,
        expired,
        &tok
      )
      .await,
      Err(TenantErr::Timeout)
    );
    let lookup = <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::resolve_auth(
      &plane,
      &valid_login,
      None,
      &tok,
    )
    .await
    .expect("lookup");
    assert_eq!(
      <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::acquire_conn_lease(
        &plane, &lookup, expired, &tok
      )
      .await,
      Err(TenantErr::Timeout)
    );

    // Lease TTL renewal, expiry eviction, and grace eviction parity.
    plane.set_lease_ttl_ms(1_000);
    plane.set_grace_ms(500);
    let lease = <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::acquire_conn_lease(
      &plane, &lookup, None, &tok,
    )
    .await
    .expect("lease");
    assert_eq!(lease.engine_id(), EngineId::S3);
    assert_eq!(plane.lease_cnt(), 1);
    plane.set_lease_clock_ms(Some(1_600));
    assert_eq!(plane.renew_li(None, &tok).await.expect("renew"), 1);
    assert_eq!(plane.lease_cnt(), 1);
    <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::release_conn_lease(&plane, lease)
      .await
      .expect("release");
    assert_eq!(plane.active_lease_cnt(), 0);
    assert_eq!(plane.grace_slice_cnt(), 1);
    assert_eq!(plane.flush_grace(None, &tok).await.expect("not expired"), 0);
    plane.set_lease_clock_ms(Some(2_100));
    assert_eq!(
      plane.flush_grace(None, &tok).await.expect("grace flushed"),
      1
    );
    assert_eq!(plane.lease_cnt(), 0);

    let lease2 = <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::acquire_conn_lease(
      &plane, &lookup, None, &tok,
    )
    .await
    .expect("lease2");
    plane.set_lease_clock_ms(Some(3_100));
    assert_eq!(plane.renew_li(None, &tok).await.expect("evict expired"), 0);
    assert_eq!(
      <TenantPlane<_> as anydb_spi_tenant::EngineAuthSpi>::release_conn_lease(&plane, lease2).await,
      Err(TenantErr::NotFound)
    );
    plane.set_lease_clock_ms(None);
    verify_lease_renew(&plane)
      .await
      .expect("verify_lease_renew conformance");

    // Destroy ownership & non-interference with unrelated pending-retire tenant D.
    let d_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "unrelated_d", None)
      .await
      .expect("d");
    let d_tid = TenantId::new(d_meta.tenant_id).expect("d tid");
    let d_tok = plane
      .prepare_tenant_destroy(d_tid, None)
      .await
      .expect("prep d");

    let a_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "own_a", None)
      .await
      .expect("a");
    let b_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "own_b", None)
      .await
      .expect("b");
    let a_tid = TenantId::new(a_meta.tenant_id).expect("a tid");
    let b_tid = TenantId::new(b_meta.tenant_id).expect("b tid");
    verify_tenant_destroy_ownership(&plane, a_tid, b_tid, active_tid)
      .await
      .expect("verify_tenant_destroy_ownership conformance");

    let destroy_single = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "single_destroy", None)
      .await
      .expect("single");
    verify_tenant_destroy(
      &plane,
      TenantId::new(destroy_single.tenant_id).expect("sid"),
    )
    .await
    .expect("verify_tenant_destroy conformance");

    // Unrelated D was NOT drained by finishing A/B/single, and can still finish with its own token.
    assert_eq!(
      plane
        .load_tenant(d_tid)
        .await
        .expect("load d")
        .map(|m| m.tenant_id),
      Some(d_tid.get())
    );
    plane
      .finish_tenant_destroy(d_tid, d_tok, None)
      .await
      .expect("finish unrelated d");
    assert!(plane.load_tenant(d_tid).await.expect("d gone").is_none());

    // Cascade destroy conformance.
    let c_parent_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "casc_p", Some("casc-p"))
      .await
      .expect("cp");
    let c_parent = TenantId::new(c_parent_meta.tenant_id).expect("cp id");
    let c_child_meta = plane
      .create_tenant(TenantId::ROOT, c_parent, "casc_c", Some("casc-c"))
      .await
      .expect("cc");
    let c_child = TenantId::new(c_child_meta.tenant_id).expect("cc id");
    plane.prepare_tenant(c_child).await.expect("prep child");
    let child_hint = format!("#{}", c_child.get());
    verify_cascade_tenant_destroy(
      &plane,
      c_parent,
      c_child,
      EngineId::PG,
      &EngineLoginReq {
        engine_id: EngineId::PG,
        tenant_hint: Some(&child_hint),
        sni_host: None,
        principal_name: "alice",
        database_name: "",
        is_tls: true,
        default_tenant: None,
      },
    )
    .await
    .expect("verify_cascade_tenant_destroy conformance");

    // EventEmitSpi parity: hop exhaustion stages error row and continues looser wildcard rules.
    #[derive(Default)]
    struct Sink {
      puts: usize,
    }
    impl EventTxnSink for Sink {
      fn put(&mut self, _key: Vec<u8>, _val: Vec<u8>) -> ProtoResult<()> {
        self.puts += 1;
        Ok(())
      }
      fn delete(&mut self, _key: Vec<u8>) -> ProtoResult<()> {
        Ok(())
      }
    }
    let ev_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "ev_t", None)
      .await
      .expect("ev_t");
    let ev_tid = TenantId::new(ev_meta.tenant_id).expect("ev tid");
    let ev_sess = AuthSession {
      tenant_id: ev_tid,
      principal_id: PrincipalId::new(1).expect("p1"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    plane
      .register_rule(&RuleArgs {
        caller: &ev_sess,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/*#put",
        target_fn_path: "worker/strict",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("strict rule");
    plane
      .register_rule(&RuleArgs {
        caller: &ev_sess,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/bucket/*#*",
        target_fn_path: "worker/loose",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 4,
        is_alert_rule: false,
      })
      .await
      .expect("loose rule");
    plane.prepare_tenant(ev_tid).await.expect("prep ev");
    let mut sink = Sink::default();
    let staged = plane
      .stage_in_txn(
        &mut sink,
        &TriggerCtx {
          trace_id: 77,
          hop_depth: 2,
        },
        &EventStageReq {
          origin_tenant_id: ev_tid,
          occurred_ms: 100,
          occurrence_id: 1,
          input: &EventInput {
            engine_id: EngineId::S3,
            source_path: "s3/bucket/k".to_owned(),
            event_kind: "put".to_owned(),
            payload: b"v".to_vec(),
          },
        },
      )
      .expect("partial hop limit continues");
    assert_eq!(staged, 1);
    assert_eq!(sink.puts, 2);
  });
}
