//! End-to-end `SO1_06` integration tests: certificate control-plane event
//! emission into the tenant outbox, retry backoff and dead-letter replay,
//! self-service trigger rule management, and cross-tenant/loop-depth isolation.

#![cfg(all(feature = "mail_send", feature = "role-sql", feature = "role-cron"))]

mod cert_trigger_e2e {
  use core::{
    cell::{Cell, RefCell},
    error::Error as CoreError,
    num::NonZeroU64,
  };
  use std::{
    fs,
    path::PathBuf,
    rc::Rc,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_mail_core::{DkimKeyring, MailPlane, SCOPE_TENANT_GLOBAL};
  use anydb_mail_server::cert::{
    decode_sealed_tls_cert_row, decrypt_sealed_tls_row, tls_cert_row_key,
  };
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_spi_kv::KvStore;
  use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_spi_worker::{FnPath, TriggerEvent, TriggerOutcome};
  use anydb_srv::admin::cert::{
    TlsCertUpsertCmd, TlsCertUpsertReq, TlsCertUpsertResp, execute_tls_cert_upsert,
    validate_upsert_request,
  };
  use anydb_tenant::{
    CertEventKind, CertEventPayload, ERR_LOOP_DEPTH_EXCEEDED, Error as TenantError, RuleArgs,
    TenantPlane,
  };
  use anydb_worker_trigger::{KvTriggerOutbox, SysErrorSink, TriggerDispatcher, WorkerInvoker};
  use hio::Runtime;
  use hio_fixture::{KEY_PEM, LOCALHOST_CERT_PEM};

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const BASE_BACKOFF_MS: u64 = 120;

  fn tls_fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
      .join("../cli/tests/data")
      .join(name)
  }

  fn current_unix_ms() -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
  }

  fn admin_session(tenant_id: TenantId) -> AuthSession {
    AuthSession {
      tenant_id,
      principal_id: PrincipalId::from_nonzero(NonZeroU64::MIN),
      engine_id: EngineId::SYS,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    }
  }

  fn system_session(tenant_id: TenantId) -> AuthSession {
    AuthSession {
      tenant_id,
      principal_id: PrincipalId::from_nonzero(NonZeroU64::MIN),
      engine_id: EngineId::SYS,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: true,
    }
  }

  async fn execute_upsert(
    kv: &MemKvStore,
    keyring: &DkimKeyring,
    tenant_id: u64,
    host_norm: &str,
    cert_pem: &str,
    key_pem: &str,
  ) -> Result<TlsCertUpsertResp, u16> {
    let now_ms = current_unix_ms();
    let req = TlsCertUpsertReq {
      tenant_id,
      host_norm: host_norm.to_owned(),
      cert_pem: cert_pem.to_owned(),
      key_pem: key_pem.to_owned(),
    };
    let (host_norm, not_before_ms, not_after_ms) = validate_upsert_request(&req, now_ms)
      .await
      .map_err(|err| err.status)?;
    let cmd = TlsCertUpsertCmd {
      tenant_id,
      host_norm,
      cert_pem: req.cert_pem,
      key_pem: req.key_pem,
      not_before_ms,
      not_after_ms,
      now_ms,
    };
    execute_tls_cert_upsert(kv, keyring, &cmd)
      .await
      .map_err(|err| err.status)
  }

  async fn provision_tenant_domain(kv: &MemKvStore, tenant_id: u64, domain: &str) -> TestResult {
    let tid = TenantId::new(tenant_id).ok_or("zero tenant_id")?;
    let plane = MailPlane::new(kv.clone(), MemObjStore::new())?;
    let base = plane
      .create_cname_base(tid, domain, SCOPE_TENANT_GLOBAL, false, 1)
      .await?;
    let (dom, _) = plane.create_domain(tid, domain, base.base_id, 0, 2).await?;
    plane.verify_domain(tid, dom.domain_id, 3).await?;
    Ok(())
  }

  #[derive(Clone)]
  struct CertTriggerInvoker {
    kv: MemKvStore,
    keyring: DkimKeyring,
    tenant_id: TenantId,
    retry_mode: Rc<Cell<bool>>,
    seen: Rc<RefCell<Vec<(String, String, String)>>>,
  }

  impl WorkerInvoker for CertTriggerInvoker {
    async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
      assert_eq!(
        path.module.as_ref(),
        "my-cdn/deploy",
        "unexpected target worker module"
      );
      let payload = String::from_utf8_lossy(&event.payload).into_owned();
      self.seen.borrow_mut().push((
        event.source_path.as_ref().to_owned(),
        event.event_kind.as_ref().to_owned(),
        payload.clone(),
      ));
      if event.event_kind.as_ref() == "replay" {
        assert!(
          payload.contains("\"replay\":true"),
          "replayed payload override missing: {payload}"
        );
      } else {
        assert_eq!(event.source_path.as_ref(), "sys/cert/example.com");
        assert!(
          payload.contains("\"domain\":\"example.com\""),
          "missing normalized domain: {payload}"
        );
        assert!(
          payload.contains("\"cert_version\":"),
          "missing cert_version: {payload}"
        );
        assert!(
          payload.contains("\"fingerprint_sha256\":\""),
          "missing fingerprint: {payload}"
        );
        assert!(
          payload.contains("\"not_after_ms\":"),
          "missing not_after_ms: {payload}"
        );
        assert!(
          payload.contains("\"event_kind\":\"cert."),
          "missing cert event kind: {payload}"
        );
        assert!(!payload.contains("key_pem"));
        assert!(!payload.contains("key_enc"));
        assert!(!payload.contains("PRIVATE KEY"));
      }

      // Worker reads the latest sealed certificate row and decrypts the PEM on demand.
      let setup_retry = |msg: &'static str| TriggerOutcome::Retry {
        code: Box::from("TEST_SETUP"),
        msg: Box::from(msg),
      };
      let Ok(key) = tls_cert_row_key(self.tenant_id.get(), "example.com") else {
        return setup_retry("tls row key unavailable");
      };
      let raw = match self.kv.get(&key, None, None).await {
        Ok(Some(raw)) => raw,
        _ => return setup_retry("tls_cert_store row unavailable"),
      };
      let Ok(row) = decode_sealed_tls_cert_row(&key, &raw) else {
        return setup_retry("decode sealed cert row failed");
      };
      let Ok(pem) = decrypt_sealed_tls_row(&self.keyring, &row) else {
        return setup_retry("decrypt cert key pem failed");
      };
      assert!(pem.contains("PRIVATE KEY"));
      assert_eq!(row.host_norm, "example.com");

      if self.retry_mode.get() && event.event_kind.as_ref() != "replay" {
        TriggerOutcome::Retry {
          code: Box::from("WORKER_RETRY"),
          msg: Box::from("transient worker failure"),
        }
      } else {
        TriggerOutcome::Ack
      }
    }
  }

  #[test]
  fn cert_trigger_control_e2e_emits_retries_replays_and_enforces_isolation() -> TestResult {
    let alt_cert_pem = fs::read_to_string(tls_fixture_path("tls_server_cert.pem"))?;
    let alt_key_pem = fs::read_to_string(tls_fixture_path("tls_server_key.pem"))?;
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async move {
      let kv = MemKvStore::new();
      let keyring = DkimKeyring::with_key(1, [0x61_u8; 32]);
      let setup_plane = TenantPlane::new(kv.clone())?;
      setup_plane.bootstrap_root(EngineMask::ALL).await?;
      let meta_a = setup_plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-a", Some("tenant-a"))
        .await?;
      let meta_b = setup_plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-b", Some("tenant-b"))
        .await?;
      let tid_a = TenantId::new(meta_a.tenant_id).ok_or("zero tenant_a id")?;
      let tid_b = TenantId::new(meta_b.tenant_id).ok_or("zero tenant_b id")?;
      provision_tenant_domain(&kv, tid_a.get(), "example.com").await?;

      let sys_a = system_session(tid_a);

      // 1. Tenant A registers a cert event rule through TenantPlane.
      let registered = setup_plane
        .register_rule(&RuleArgs {
          caller: &sys_a,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::SYS,
          source_pattern: "sys/cert/example.com",
          target_fn_path: "/my-cdn/deploy",
          max_attempts: 2,
          base_backoff_ms: BASE_BACKOFF_MS,
          max_depth: 4,
          is_alert_rule: false,
        })
        .await?;
      assert_eq!(registered.source_prefix, "sys/cert/example.com");
      assert_eq!(registered.target_path, "my-cdn/deploy");
      assert_eq!(registered.max_depth, 4);
      assert!(registered.enabled);
      let rule_id = registered.rule_id;

      // 2. List, fetch, disable, re-enable, and delete operations remain tenant scoped.
      let listed = setup_plane.list_rules(tid_a).await?;
      assert_eq!(listed.len(), 1);
      assert_eq!(listed[0].rule_id, rule_id);

      let got = setup_plane.get_rule(tid_a, rule_id).await?;
      assert_eq!(got.as_ref().map(|rule| rule.rule_id), Some(rule_id));

      assert!(setup_plane.set_rule_enabled(tid_a, rule_id, false).await?);
      assert!(setup_plane.set_rule_enabled(tid_a, rule_id, true).await?);

      // 3. Cross-tenant target path and source prefix escalation are rejected.
      for (src, dst) in [
        (
          String::from("sys/cert/example.com"),
          format!("tenant/{}/deploy", tid_b.get()),
        ),
        (
          String::from("sys/cert/example.com"),
          String::from("@tenant-b/deploy"),
        ),
        (
          format!("tenant/{}/events", tid_b.get()),
          String::from("/my-cdn/deploy"),
        ),
      ] {
        let err = setup_plane
          .register_rule(&RuleArgs {
            caller: &sys_a,
            scope: EventScope::SelfOnly,
            engine_id: EngineId::SYS,
            source_pattern: &src,
            target_fn_path: &dst,
            max_attempts: 2,
            base_backoff_ms: BASE_BACKOFF_MS,
            max_depth: 4,
            is_alert_rule: false,
          })
          .await;
        assert!(
          matches!(err, Err(TenantError::InvalidRow(_))),
          "cross-tenant rule must fail: {err:?}"
        );
      }

      // 4. Certificate v1 upsert emits sanitized cert.issued into the tenant outbox.
      let v1 = execute_upsert(
        &kv,
        &keyring,
        tid_a.get(),
        "example.com",
        LOCALHOST_CERT_PEM,
        KEY_PEM,
      )
      .await
      .map_err(|status| format!("v1 upsert failed with status {status}"))?;
      assert!(v1.ok && !v1.unchanged);
      assert_eq!(v1.version, 1);

      let retry_mode = Rc::new(Cell::new(false));
      let seen = Rc::new(RefCell::new(Vec::new()));
      let dispatcher = TriggerDispatcher::new(
        KvTriggerOutbox::new(kv.clone()),
        CertTriggerInvoker {
          kv: kv.clone(),
          keyring: keyring.clone(),
          tenant_id: tid_a,
          retry_mode: Rc::clone(&retry_mode),
          seen: Rc::clone(&seen),
        },
        SysErrorSink::new(kv.clone()),
      );
      let issued_dispatch = dispatcher
        .dispatch_once(current_unix_ms().saturating_add(1), 8)
        .await
        .map_err(|err| format!("dispatch issued: {err}"))?;
      assert_eq!(issued_dispatch.polled, 1);
      assert_eq!(issued_dispatch.delivered, 1);
      assert_eq!(issued_dispatch.terminal_failed, 0);
      {
        let seen_li = seen.borrow();
        assert_eq!(seen_li.len(), 1);
        assert_eq!(seen_li[0].1, "cert.issued");
      }

      // 5. Certificate renewal returns retry, backs off by base_backoff_ms, and dead-letters.
      retry_mode.set(true);
      let v2 = execute_upsert(
        &kv,
        &keyring,
        tid_a.get(),
        "example.com",
        &alt_cert_pem,
        &alt_key_pem,
      )
      .await
      .map_err(|status| format!("v2 upsert failed with status {status}"))?;
      assert!(v2.ok && !v2.unchanged);
      assert_eq!(v2.version, 2);

      let retry_now = current_unix_ms().saturating_add(1);
      let first_retry = dispatcher
        .dispatch_once(retry_now, 8)
        .await
        .map_err(|err| format!("dispatch retry 1: {err}"))?;
      assert_eq!(first_retry.polled, 1);
      assert_eq!(first_retry.delivered, 0);
      assert_eq!(first_retry.retried, 1);
      assert_eq!(first_retry.terminal_failed, 0);

      let next_due = dispatcher
        .next_due_ms()
        .await
        .map_err(|err| format!("next due: {err}"))?
        .ok_or("missing retry schedule")?;
      assert!(
        next_due >= retry_now.saturating_add(BASE_BACKOFF_MS),
        "retry must honor base_backoff_ms: next_due={next_due} retry_now={retry_now}"
      );
      let exhausted = dispatcher
        .dispatch_once(next_due, 8)
        .await
        .map_err(|err| format!("dispatch retry 2: {err}"))?;
      assert_eq!(exhausted.polled, 1);
      assert_eq!(exhausted.delivered, 0);
      assert_eq!(exhausted.retried, 0);
      assert_eq!(exhausted.terminal_failed, 1);

      // 6. Read-only trigger_error table exposes the dead letter for Tenant A only.
      let err_list = setup_plane.list_trigger_errors(tid_a, 100).await?;
      assert_eq!(err_list.len(), 1);
      let retry_error = err_list[0].clone();
      assert_eq!(retry_error.rule_id, rule_id);
      assert!(retry_error.message.contains("WORKER_RETRY"));
      let retry_error_id = retry_error.error_id;

      let err_get = setup_plane.get_trigger_error(tid_a, retry_error_id).await?;
      assert_eq!(
        err_get.as_ref().map(|err| err.error_id),
        Some(retry_error_id)
      );

      // Tenant B has no visibility into Tenant A's dead letters.
      let cross_err = setup_plane.list_trigger_errors(tid_b, 100).await?;
      assert!(cross_err.is_empty());

      // 7. Simulated cert.expiring and cert.failed events emit sanitized payloads.
      retry_mode.set(false);
      for kind in ["cert.expiring", "cert.failed"] {
        let event_kind = CertEventKind::parse(kind).ok_or("invalid cert event kind")?;
        let cert = CertEventPayload {
          tenant_id: tid_a.get(),
          domain: String::from("Example.COM."),
          cert_version: 2,
          fingerprint_sha256: String::from("a1b2c3d4"),
          not_after_ms: 1_900_000_000_000_u64,
          event_kind,
        };
        let source_path = cert.source_path()?;
        let staged = setup_plane.emit_cert_event(&sys_a, &cert, None).await?;
        assert_eq!(staged, 1);
        assert_eq!(source_path, "sys/cert/example.com");
      }
      let sim_dispatch = dispatcher
        .dispatch_once(current_unix_ms().saturating_add(1), 8)
        .await
        .map_err(|err| format!("dispatch simulated: {err}"))?;
      assert_eq!(sim_dispatch.delivered, 2);

      // 8. Exceeding max_depth cuts the chain and writes LOOP_DEPTH_EXCEEDED.
      let loop_plane = TenantPlane::new(kv.clone())?;
      loop_plane.prepare_tenant(tid_a).await?;
      let session_a = admin_session(tid_a);
      let loop_cert = CertEventPayload {
        tenant_id: tid_a.get(),
        domain: String::from("example.com"),
        cert_version: 4,
        fingerprint_sha256: String::from("cafebabe"),
        not_after_ms: 1_900_000_000_000,
        event_kind: CertEventKind::Expiring,
      };
      let loop_staged = loop_plane
        .emit_cert_event(
          &session_a,
          &loop_cert,
          Some(TriggerCtx {
            trace_id: 777,
            hop_depth: 4,
          }),
        )
        .await?;
      assert_eq!(loop_staged, 0, "loop cut must not stage outbox events");

      let errs_after_loop = setup_plane.list_trigger_errors(tid_a, 100).await?;
      let loop_error = errs_after_loop
        .iter()
        .find(|err| err.code == ERR_LOOP_DEPTH_EXCEEDED)
        .ok_or("missing LOOP_DEPTH_EXCEEDED trigger_error row")?
        .clone();
      assert_eq!(loop_error.hop_depth, 4);
      assert!(loop_error.message.contains("LOOP_DEPTH_EXCEEDED"));

      // Loop-broken dead letters are not replayable; transient ones are.
      let loop_replay = setup_plane
        .replay_trigger_error(&sys_a, loop_error.error_id, None)
        .await;
      assert!(
        matches!(loop_replay, Err(TenantError::InvalidRow(_))),
        "loop dead letter must not be replayable: {loop_replay:?}"
      );

      // Spoofing another tenant on the public emitter is rejected before staging.
      let cross_cert = CertEventPayload {
        tenant_id: tid_b.get(),
        domain: String::from("victim.example.com"),
        cert_version: 1,
        fingerprint_sha256: String::from("deadbeef"),
        not_after_ms: 1_900_000_000_000,
        event_kind: CertEventKind::Renewed,
      };
      assert!(matches!(
        loop_plane
          .emit_cert_event(&session_a, &cross_cert, None)
          .await,
        Err(TenantError::PermissionDenied)
      ));

      // 9. Manual dead-letter replay succeeds and delivers the replayed event.
      let replayed_event_id = setup_plane
        .replay_trigger_error(&sys_a, retry_error_id, Some(b"{\"replay\":true}"))
        .await?;
      assert!(replayed_event_id > 0);

      let replay_dispatch = dispatcher
        .dispatch_once(current_unix_ms().saturating_add(1), 8)
        .await
        .map_err(|err| format!("dispatch replay: {err}"))?;
      assert_eq!(replay_dispatch.delivered, 1);
      assert!(
        seen
          .borrow()
          .iter()
          .any(|(_, kind, payload)| kind == "replay" && payload.contains("\"replay\":true"))
      );

      let errs_final = setup_plane.list_trigger_errors(tid_a, 16).await?;
      assert!(
        errs_final.iter().all(|err| err.error_id != retry_error_id),
        "replayed dead letter must be removed from trigger_error"
      );
      assert!(
        errs_final
          .iter()
          .any(|err| err.error_id == loop_error.error_id)
      );

      // 10. Delete the rule cleanly through TenantPlane.
      assert!(setup_plane.remove_rule(tid_a, rule_id).await?);
      Ok::<(), Box<dyn CoreError>>(())
    }))?;
    Ok(())
  }
}
