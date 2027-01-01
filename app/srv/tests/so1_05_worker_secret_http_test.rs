//! End-to-end `SO1_05` HTTP integration tests for tenant `worker:deploy` auth
//! and `/api/v1/worker/secret` envelope-encrypted CRUD without plaintext echo.

#![cfg(all(feature = "worker_workerd", feature = "role-sql"))]

mod so1_05_http {
  use core::{cell::RefCell, error::Error as CoreError, num::NonZeroU64, time::Duration};
  use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
    rc::Rc,
    time::{Instant, SystemTime, UNIX_EPOCH},
  };

  use anydb_mock_kv::MemKvStore;
  use anydb_net::Shutdown;
  use anydb_rel_sys::{WORKER_SECRET_COL_CIPHERTEXT, WORKER_SECRET_SCHEMA};
  use anydb_spi_tenant::{
    ApiTokenIssueReq, ApiTokenRevokeReq, AuthSession, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask,
    TriggerCtx,
  };
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_spi_worker::{FnPath, WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerQuota};
  use anydb_srv::admin::{
    MetricsSnapshot, WorkerSecretDeleteResp, WorkerSecretListResp, WorkerSecretUpsertResp,
    http::{AdminState, DeployReply, deploy_channel, serve_with_report_and_usage},
    serve_worker_secrets, worker_secret_channel,
  };
  use anydb_tenant::TenantPlane;
  use anydb_worker_host::{WorkerSecretCache, WorkerSecretKeyring};
  use hio::{
    Either, Runtime,
    buf::{AsyncReadRent, WriteRentExt},
    current_net_core, spawn_local,
    tcp::TcpStream,
  };
  use hio_exec::{sleep, timeout};

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);

  struct HttpReply {
    status: u16,
    www_authenticate: Option<String>,
    body: String,
  }

  fn free_addr() -> TestResult<SocketAddr> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?)
  }

  fn admin_session(tenant_id: TenantId) -> AuthSession {
    AuthSession {
      tenant_id,
      principal_id: PrincipalId::from_nonzero(NonZeroU64::MIN),
      engine_id: EngineId::WORKER,
      cap_mask: CapMask::TENANT_ADMIN,
      trigger_ctx: TriggerCtx::default(),
      is_system: true,
    }
  }

  fn current_unix_ms() -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .ok()
      .and_then(|dur| u64::try_from(dur.as_millis()).ok())
      .unwrap_or(0)
  }

  struct TenantTokenSpec<'a> {
    tenant_id: TenantId,
    principal_id: PrincipalId,
    engine_mask: EngineMask,
    cap_mask: CapMask,
    label: &'a str,
    expires_ms: Option<u64>,
  }

  async fn issue_tenant_token(
    plane: &TenantPlane<MemKvStore>,
    spec: TenantTokenSpec<'_>,
  ) -> TestResult<(u64, String)> {
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: spec.tenant_id,
        caller_principal_id: spec.principal_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(spec.principal_id),
        label: spec.label,
        engine_mask: spec.engine_mask,
        cap_mask: spec.cap_mask,
        resource_id: None,
        expires_ms: spec.expires_ms,
      })
      .await?;
    Ok((issued.credential_id, issued.token))
  }

  async fn raw_http(addr: SocketAddr, req_bytes: Vec<u8>) -> Result<HttpReply, String> {
    let mut stream = timeout(
      Duration::from_millis(500),
      TcpStream::connect(current_net_core(), addr),
    )
    .await
    .map_err(|_| String::from("connect timed out"))?
    .map_err(|err| format!("connect failed: {err}"))?;
    let (written, _) = stream.write_all(req_bytes).await;
    written.map_err(|err| format!("write failed: {err}"))?;

    let mut raw = Vec::new();
    loop {
      let (res, chunk) = timeout(
        Duration::from_millis(500),
        stream.read(vec![0_u8; 16 * 1024]),
      )
      .await
      .map_err(|_| String::from("read timed out"))?;
      let cnt = res.map_err(|err| format!("read failed: {err}"))?;
      if cnt == 0 {
        break;
      }
      raw.extend_from_slice(&chunk.as_slice()[..cnt]);
    }
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text
      .split_once("\r\n\r\n")
      .ok_or_else(|| format!("malformed http response: {text}"))?;
    let mut lines = head.lines();
    let status_line = lines.next().unwrap_or("");
    let status = status_line
      .split_whitespace()
      .nth(1)
      .and_then(|s| s.parse::<u16>().ok())
      .ok_or_else(|| format!("invalid status line: {status_line}"))?;
    let mut www_authenticate = None;
    for line in lines {
      if let Some((name, val)) = line.split_once(':')
        && name.trim().eq_ignore_ascii_case("www-authenticate")
      {
        www_authenticate = Some(val.trim().to_owned());
      }
    }
    Ok(HttpReply {
      status,
      www_authenticate,
      body: body.to_owned(),
    })
  }

  async fn send_http(
    addr: SocketAddr,
    method: &str,
    target: &str,
    auth_header: Option<&str>,
    body: Option<&str>,
  ) -> Result<HttpReply, String> {
    let payload = body.unwrap_or("");
    let mut req = format!(
      "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
      payload.len()
    );
    if body.is_some() {
      req.push_str("Content-Type: application/json\r\n");
    }
    if let Some(auth) = auth_header {
      req.push_str("Authorization: ");
      req.push_str(auth);
      req.push_str("\r\n");
    }
    req.push_str("\r\n");
    req.push_str(payload);

    let deadline = Instant::now() + READY_DEADLINE;
    loop {
      match raw_http(addr, req.as_bytes().to_vec()).await {
        Ok(resp) => return Ok(resp),
        Err(_) if Instant::now() < deadline => sleep(POLL_STEP).await,
        Err(err) => return Err(err),
      }
    }
  }

  fn deploy_payload(tenant_id: u64, worker_name: &str) -> String {
    sonic_rs::json!({
      "manifest": {
        "tenant_id": tenant_id,
        "name": worker_name,
        "entry": "index.js",
        "chunk_li": [],
        "binding_li": [],
        "bucket_li": [],
        "cron_li": [],
        "compat_date": "2026-01-01"
      },
      "chunk_li": []
    })
    .to_string()
  }

  fn test_bundle(tenant_id: TenantId, worker_name: &str) -> WorkerBundle {
    WorkerBundle {
      path: FnPath {
        tenant_id,
        module: Box::from(worker_name),
        sub_path: Box::from("/"),
        version: Some(Box::from("v1")),
      },
      compat_date: Box::from("2026-01-01"),
      compat_flag_li: Vec::new(),
      entry: Box::from("index.js"),
      chunk_li: vec![WorkerChunk {
        path: Box::from("index.js"),
        kind: WorkerChunkKind::Esm,
        data: b"export default { fetch() { return new Response('ok'); } }".to_vec(),
      }],
      db_binding_li: Vec::new(),
      bucket_binding_li: Vec::new(),
      email_binding_li: Vec::new(),
      valkey_binding_li: Vec::new(),
      env_var_li: Vec::new(),
      quota: WorkerQuota::default(),
    }
  }

  #[test]
  fn admin_worker_deploy_and_secret_http_tenant_isolation() -> TestResult {
    assert!(
      WORKER_SECRET_SCHEMA
        .hidden_col_li
        .contains(&WORKER_SECRET_COL_CIPHERTEXT),
      "ciphertext column must remain hidden from sql projections"
    );

    let addr = free_addr()?;
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let plane = TenantPlane::new(kv.clone())?;
      plane
        .bootstrap_root_atomic("root_admin", 0, b"root-verifier", EngineMask::ALL)
        .await?;
      let tenant_a = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant_a", Some("tenant-a"))
        .await?;
      let tenant_b = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant_b", Some("tenant-b"))
        .await?;
      let tid_a = TenantId::new(tenant_a.tenant_id).ok_or("zero tenant_a")?;
      let tid_b = TenantId::new(tenant_b.tenant_id).ok_or("zero tenant_b")?;

      let caller_a = admin_session(tid_a);
      let caller_b = admin_session(tid_b);

      let p_a = plane
        .create_principal(&caller_a, "admin-a", CapMask::TENANT_ADMIN)
        .await?;
      let p_b = plane
        .create_principal(&caller_b, "admin-b", CapMask::TENANT_ADMIN)
        .await?;
      let p_a_id = PrincipalId::new(p_a.principal_id).ok_or("invalid principal a")?;
      let p_b_id = PrincipalId::new(p_b.principal_id).ok_or("invalid principal b")?;

      let auth_plane = Rc::new(TenantPlane::new(kv.clone())?);
      let worker_engine_mask = EngineMask::from_raw(1_u64 << EngineId::WORKER.get());
      let pg_engine_mask = EngineMask::from_raw(1_u64 << EngineId::PG.get());
      let (_, tok_a) = issue_tenant_token(
        &auth_plane,
        TenantTokenSpec {
          tenant_id: tid_a,
          principal_id: p_a_id,
          engine_mask: worker_engine_mask,
          cap_mask: CapMask::TENANT_ADMIN,
          label: "tenant-a",
          expires_ms: None,
        },
      )
      .await?;
      let (_, tok_b) = issue_tenant_token(
        &auth_plane,
        TenantTokenSpec {
          tenant_id: tid_b,
          principal_id: p_b_id,
          engine_mask: worker_engine_mask,
          cap_mask: CapMask::TENANT_ADMIN,
          label: "tenant-b",
          expires_ms: None,
        },
      )
      .await?;
      let (dis_credential_id, tok_dis) = issue_tenant_token(
        &auth_plane,
        TenantTokenSpec {
          tenant_id: tid_a,
          principal_id: p_a_id,
          engine_mask: worker_engine_mask,
          cap_mask: CapMask::TENANT_ADMIN,
          label: "disabled",
          expires_ms: None,
        },
      )
      .await?;
      assert!(
        auth_plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id: tid_a,
            caller_principal_id: p_a_id,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id: dis_credential_id,
          })
          .await?
      );
      let (_, tok_exp) = issue_tenant_token(
        &auth_plane,
        TenantTokenSpec {
          tenant_id: tid_a,
          principal_id: p_a_id,
          engine_mask: worker_engine_mask,
          cap_mask: CapMask::TENANT_ADMIN,
          label: "expired",
          expires_ms: Some(current_unix_ms().saturating_add(500)),
        },
      )
      .await?;
      let (_, tok_other_scope) = issue_tenant_token(
        &auth_plane,
        TenantTokenSpec {
          tenant_id: tid_a,
          principal_id: p_a_id,
          engine_mask: pg_engine_mask,
          cap_mask: CapMask::TENANT_ADMIN,
          label: "pg-admin",
          expires_ms: None,
        },
      )
      .await?;
      let root_principal = PrincipalId::new(1).ok_or("invalid root principal")?;
      let (_, admin_token) = issue_tenant_token(
        &auth_plane,
        TenantTokenSpec {
          tenant_id: TenantId::ROOT,
          principal_id: root_principal,
          engine_mask: worker_engine_mask,
          cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN),
          label: "platform-admin",
          expires_ms: None,
        },
      )
      .await?;
      let mut tampered = tok_a.clone();
      tampered.push('x');

      let keyring = WorkerSecretKeyring::from_single(7, [0x42_u8; 32])?;
      let stop = Shutdown::new();
      let (deploy_tx, deploy_rx) = deploy_channel();
      let (secret_tx, secret_rx) = worker_secret_channel();
      let forwarded_deploy_cnt = Rc::new(RefCell::new(0_usize));
      let forwarded_ref = Rc::clone(&forwarded_deploy_cnt);

      let state = AdminState::new(
        Rc::new(RefCell::new(MetricsSnapshot::default())),
        None,
        None,
        None,
      )
      .with_deploy(deploy_tx)
      .with_worker_secret(secret_tx);
      let state = state.with_auth_plane(auth_plane);

      let admin_handle = spawn_local(serve_with_report_and_usage(addr, state, stop.clone()));
      let secret_handle = spawn_local(serve_worker_secrets(
        plane,
        keyring.clone(),
        secret_rx,
        stop.clone(),
      ));
      let deploy_stop = stop.clone();
      let deploy_handle = spawn_local(async move {
        loop {
          match hio::select(deploy_rx.recv(), deploy_stop.wait()).await {
            Either::Left(Ok(req)) => {
              *forwarded_ref.borrow_mut() += 1;
              let _ = req
                .reply
                .send(DeployReply::Ok(String::from("etag-v1")))
                .await;
            }
            _ => break,
          }
        }
      });

      let auth_admin = format!("Bearer {admin_token}");
      let auth_a = format!("Bearer {tok_a}");
      let auth_b = format!("Bearer {tok_b}");

      // 1. Unauthenticated / invalid / disabled / expired tokens get 401; wrong-engine tokens get 403.
      let unauth = send_http(
        addr,
        "POST",
        "/api/v1/worker/secret",
        None,
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY",
            "secret_value": "sec-1"
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(unauth.status, 401);
      assert_eq!(unauth.www_authenticate.as_deref(), Some("Bearer"));

      sleep(Duration::from_millis(550)).await;
      for bad_tok in [String::from("wrong-admin"), tok_dis, tok_exp, tampered] {
        let bad_auth = format!("Bearer {bad_tok}");
        let r_dep = send_http(
          addr,
          "POST",
          "/api/v1/worker/deploy",
          Some(&bad_auth),
          Some(&deploy_payload(tid_a.get(), "app")),
        )
        .await?;
        assert_eq!(r_dep.status, 401);
        let r_sec = send_http(
          addr,
          "GET",
          &format!(
            "/api/v1/worker/secret?tenant_id={}&worker_name=app",
            tid_a.get()
          ),
          Some(&bad_auth),
          None,
        )
        .await?;
        assert_eq!(r_sec.status, 401);
      }
      let other_scope_auth = format!("Bearer {tok_other_scope}");
      let r_dep = send_http(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&other_scope_auth),
        Some(&deploy_payload(tid_a.get(), "app")),
      )
      .await?;
      assert_eq!(r_dep.status, 403);
      let r_sec = send_http(
        addr,
        "GET",
        &format!(
          "/api/v1/worker/secret?tenant_id={}&worker_name=app",
          tid_a.get()
        ),
        Some(&other_scope_auth),
        None,
      )
      .await?;
      assert_eq!(r_sec.status, 403);

      // 2. Tenant A deploy allowed for A, forbidden (403) for B; never reaches deploy handler.
      let ok_dep_a = send_http(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&auth_a),
        Some(&deploy_payload(tid_a.get(), "app")),
      )
      .await?;
      assert_eq!(ok_dep_a.status, 200);
      assert_eq!(*forwarded_deploy_cnt.borrow(), 1);

      let cross_dep_ab = send_http(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&auth_a),
        Some(&deploy_payload(tid_b.get(), "app")),
      )
      .await?;
      assert_eq!(cross_dep_ab.status, 403);
      assert_eq!(*forwarded_deploy_cnt.borrow(), 1);

      let ok_dep_b = send_http(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&auth_b),
        Some(&deploy_payload(tid_b.get(), "app")),
      )
      .await?;
      assert_eq!(ok_dep_b.status, 200);
      assert_eq!(*forwarded_deploy_cnt.borrow(), 2);

      // Platform admin can deploy for any tenant.
      let admin_dep_b = send_http(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&auth_admin),
        Some(&deploy_payload(tid_b.get(), "app")),
      )
      .await?;
      assert_eq!(admin_dep_b.status, 200);
      assert_eq!(*forwarded_deploy_cnt.borrow(), 3);

      // 3. Tenant A creates & rotates secret; GET returns metadata only without plaintext/ciphertext.
      let secret_v1 = "super-secret-value-v1";
      let secret_v2 = "rotated-secret-value-v2";
      let post_a1 = send_http(
        addr,
        "POST",
        "/api/v1/worker/secret",
        Some(&auth_a),
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY",
            "secret_value": secret_v1
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(post_a1.status, 200);
      let up1: WorkerSecretUpsertResp = sonic_rs::from_str(&post_a1.body)?;
      assert!(up1.ok && up1.key_ver == 7 && up1.updated_ms > 0);

      let post_a2 = send_http(
        addr,
        "POST",
        "/api/v1/worker/secret",
        Some(&auth_a),
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY",
            "secret_value": secret_v2
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(post_a2.status, 200);
      let up2: WorkerSecretUpsertResp = sonic_rs::from_str(&post_a2.body)?;
      assert!(up2.ok && up2.key_ver == 7 && up2.updated_ms >= up1.updated_ms);

      let list_a = send_http(
        addr,
        "GET",
        &format!(
          "/api/v1/worker/secret?tenant_id={}&worker_name=app",
          tid_a.get()
        ),
        Some(&auth_a),
        None,
      )
      .await?;
      assert_eq!(list_a.status, 200);
      assert!(!list_a.body.contains(secret_v1));
      assert!(!list_a.body.contains(secret_v2));
      assert!(!list_a.body.contains("ciphertext"));
      assert!(!list_a.body.contains("secret_value"));
      let listed: WorkerSecretListResp = sonic_rs::from_str(&list_a.body)?;
      assert_eq!(listed.secret_li.len(), 1);
      assert_eq!(listed.secret_li[0].secret_key, "API_KEY");
      assert!(listed.secret_li[0].updated_ms > 0);

      // Verify runtime decryption from KV yields `secret_v2`.
      let mut cache = WorkerSecretCache::new();
      assert!(
        cache
          .refresh_worker_from_kv(&kv, tid_a, "app", &keyring)
          .await?
      );
      let mut bundle = test_bundle(tid_a, "app");
      cache.inject_into_bundle(&mut bundle)?;
      assert_eq!(
        bundle.env_var_li,
        vec![(Box::from("API_KEY"), Box::from(secret_v2))]
      );

      // 4. Cross-tenant secret access (POST / GET / DELETE) returns 403.
      let cross_post_ba = send_http(
        addr,
        "POST",
        "/api/v1/worker/secret",
        Some(&auth_b),
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY",
            "secret_value": "evil"
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(cross_post_ba.status, 403);

      let cross_get_ba = send_http(
        addr,
        "GET",
        &format!(
          "/api/v1/worker/secret?tenant_id={}&worker_name=app",
          tid_a.get()
        ),
        Some(&auth_b),
        None,
      )
      .await?;
      assert_eq!(cross_get_ba.status, 403);

      let cross_del_ba = send_http(
        addr,
        "DELETE",
        "/api/v1/worker/secret",
        Some(&auth_b),
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY"
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(cross_del_ba.status, 403);

      // 5. Platform admin can inspect & delete Tenant A secret cleanly.
      let admin_get_a = send_http(
        addr,
        "GET",
        &format!(
          "/api/v1/worker/secret?tenant_id={}&worker_name=app",
          tid_a.get()
        ),
        Some(&auth_admin),
        None,
      )
      .await?;
      assert_eq!(admin_get_a.status, 200);
      assert!(!admin_get_a.body.contains(secret_v2));

      let del_a = send_http(
        addr,
        "DELETE",
        "/api/v1/worker/secret",
        Some(&auth_a),
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY"
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(del_a.status, 200);
      let del_resp: WorkerSecretDeleteResp = sonic_rs::from_str(&del_a.body)?;
      assert!(del_resp.ok && del_resp.deleted);

      let del_a_again = send_http(
        addr,
        "DELETE",
        "/api/v1/worker/secret",
        Some(&auth_admin),
        Some(
          &sonic_rs::json!({
            "tenant_id": tid_a.get(),
            "worker_name": "app",
            "secret_key": "API_KEY"
          })
          .to_string(),
        ),
      )
      .await?;
      assert_eq!(del_a_again.status, 200);
      let del_again: WorkerSecretDeleteResp = sonic_rs::from_str(&del_a_again.body)?;
      assert!(del_again.ok && !del_again.deleted);

      let list_after = send_http(
        addr,
        "GET",
        &format!(
          "/api/v1/worker/secret?tenant_id={}&worker_name=app",
          tid_a.get()
        ),
        Some(&auth_a),
        None,
      )
      .await?;
      assert_eq!(list_after.status, 200);
      let after_resp: WorkerSecretListResp = sonic_rs::from_str(&list_after.body)?;
      assert!(after_resp.secret_li.is_empty());

      assert!(
        cache
          .refresh_worker_from_kv(&kv, tid_a, "app", &keyring)
          .await?
      );
      let mut empty_bundle = test_bundle(tid_a, "app");
      cache.inject_into_bundle(&mut empty_bundle)?;
      assert!(empty_bundle.env_var_li.is_empty());

      stop.trigger();
      let _ = admin_handle.await;
      let _ = secret_handle.await;
      let _ = deploy_handle.await;
      Ok::<(), Box<dyn CoreError>>(())
    }))?;
    Ok(())
  }
}
