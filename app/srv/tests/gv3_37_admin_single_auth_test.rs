//! `GV3_37` admin control-plane regression tests:
//! - tenant and administrator `adb1` tokens pass per-route authentication once;
//! - the shared `percent_decode` primitive serves both query decoders.

#![cfg(all(feature = "worker_workerd", feature = "role-sql"))]

mod gv3_37_admin_single_auth {
  use core::{cell::RefCell, error::Error as CoreError, time::Duration};
  use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
    rc::Rc,
    time::Instant,
  };

  use anydb_mock_kv::MemKvStore;
  use anydb_net::Shutdown;
  use anydb_spi_tenant::{
    ApiTokenIssueReq, AuthSession, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask, CreateChildReq,
    TriggerCtx,
  };
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_srv::admin::{
    MetricsSnapshot, WorkerSecretRx,
    http::{AdminState, DeployReply, deploy_channel, percent_decode, serve_with_report_and_usage},
    worker_secret::{
      WorkerSecretCmd, WorkerSecretErr, WorkerSecretListResp, worker_secret_channel,
    },
  };
  use anydb_tenant::TenantPlane;
  use hio::{
    Runtime,
    buf::{AsyncReadRent, WriteRentExt},
    current_net_core, spawn_local,
    tcp::TcpStream,
  };
  use hio_exec::{sleep, timeout};

  type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

  const TENANT_RAW_ID: u64 = 7;
  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);

  struct HttpReply {
    status: u16,
    head: String,
    body: String,
  }

  fn free_addr() -> TestResult<SocketAddr> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?)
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
    let status_line = head.lines().next().unwrap_or("");
    let status = status_line
      .split_whitespace()
      .nth(1)
      .and_then(|raw| raw.parse::<u16>().ok())
      .ok_or_else(|| format!("invalid status line: {status_line}"))?;
    Ok(HttpReply {
      status,
      head: head.to_owned(),
      body: body.to_owned(),
    })
  }

  async fn send_http(
    addr: SocketAddr,
    method: &str,
    target: &str,
    auth: Option<&str>,
    body: &str,
  ) -> Result<HttpReply, String> {
    let mut req = format!(
      "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
      body.len()
    );
    if !body.is_empty() {
      req.push_str("Content-Type: application/json\r\n");
    }
    if let Some(auth) = auth {
      req.push_str("Authorization: ");
      req.push_str(auth);
      req.push_str("\r\n");
    }
    req.push_str("\r\n");
    req.push_str(body);

    let deadline = Instant::now() + READY_DEADLINE;
    loop {
      match raw_http(addr, req.as_bytes().to_vec()).await {
        Ok(reply) => return Ok(reply),
        Err(_) if Instant::now() < deadline => sleep(POLL_STEP).await,
        Err(err) => return Err(err),
      }
    }
  }

  async fn serve_worker_secret_stub(rx: WorkerSecretRx) {
    while let Ok(cmd) = rx.recv().await {
      match cmd {
        WorkerSecretCmd::List {
          tenant_id,
          worker_name,
          reply,
        } => {
          let _ = reply
            .send(Ok(WorkerSecretListResp {
              ok: true,
              tenant_id,
              worker_name,
              secret_li: Vec::new(),
            }))
            .await;
        }
        WorkerSecretCmd::Upsert { reply, .. } => {
          let _ = reply.send(Err(stub_reject())).await;
        }
        WorkerSecretCmd::Delete { reply, .. } => {
          let _ = reply.send(Err(stub_reject())).await;
        }
      }
    }
  }

  fn stub_reject() -> WorkerSecretErr {
    WorkerSecretErr {
      status: 500,
      message: String::from("stub rejects command"),
    }
  }

  #[test]
  fn tenant_token_request_verifies_once_and_shared_decoder_agrees() -> TestResult {
    for (raw, want) in [
      ("app", Some("app")),
      ("app%2Fsub", Some("app/sub")),
      ("a+b%20c", Some("a b c")),
      ("%E4%B8%AD", Some("\u{4e2d}")),
      ("%2", None),
      ("abc%", None),
      ("%ZZ", None),
      ("%FF", None),
    ] {
      assert_eq!(
        percent_decode(raw).as_deref(),
        want,
        "percent_decode({raw}) diverged"
      );
    }

    let addr = free_addr()?;
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async move {
      let stop = Shutdown::new();
      let (deploy_tx, deploy_rx) = deploy_channel();
      let (secret_tx, secret_rx) = worker_secret_channel();
      let deploy_cnt = Rc::new(RefCell::new(0_usize));

      let _secret_task = spawn_local(serve_worker_secret_stub(secret_rx));
      let deploy_ref = Rc::clone(&deploy_cnt);
      let _deploy_task = spawn_local(async move {
        while let Ok(req) = deploy_rx.recv().await {
          *deploy_ref.borrow_mut() += 1;
          let _ = req
            .reply
            .send(DeployReply::Ok(String::from("etag-v1")))
            .await;
        }
      });

      let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
      plane.bootstrap_root(EngineMask::ALL).await?;
      let tenant_id = TenantId::new(TENANT_RAW_ID).ok_or("invalid tenant id")?;
      plane
        .create_child(CreateChildReq {
          caller: TenantId::ROOT,
          parent_id: TenantId::ROOT,
          name: "tenant-7",
          route_slug: Some("tenant-7"),
          requested: Some(tenant_id),
          timeout: None,
        })
        .await?;
      let tenant_session = AuthSession {
        tenant_id,
        principal_id: PrincipalId::new(1).ok_or("invalid principal")?,
        engine_id: EngineId::SYS,
        cap_mask: CapMask::TENANT_ADMIN,
        trigger_ctx: TriggerCtx::default(),
        is_system: true,
      };
      let tenant_principal = plane
        .create_principal(&tenant_session, "deploy-admin", CapMask::TENANT_ADMIN)
        .await?;
      let tenant_principal_id =
        PrincipalId::new(tenant_principal.principal_id).ok_or("invalid tenant principal")?;
      let engine_mask =
        EngineMask::from_raw((1_u64 << EngineId::WORKER.get()) | (1_u64 << EngineId::PG.get()));
      let tenant_issued = plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id,
          caller_principal_id: tenant_principal_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(tenant_principal_id),
          label: "tenant-7",
          engine_mask,
          cap_mask: CapMask::TENANT_ADMIN,
          resource_id: None,
          expires_ms: None,
        })
        .await?;
      let root_principal = PrincipalId::new(1).ok_or("invalid root principal")?;
      let admin_issued = plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: TenantId::ROOT,
          caller_principal_id: root_principal,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(root_principal),
          label: "admin",
          engine_mask,
          cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN),
          resource_id: None,
          expires_ms: None,
        })
        .await?;

      let state = AdminState::new(
        Rc::new(RefCell::new(MetricsSnapshot::default())),
        None,
        None,
        None,
      )
      .with_deploy(deploy_tx)
      .with_worker_secret(secret_tx);
      let state = state.with_auth_plane(plane);

      let srv_stop = stop.clone();
      let srv_handle =
        spawn_local(async move { serve_with_report_and_usage(addr, state, srv_stop).await });

      let auth_tenant = format!("Bearer {}", tenant_issued.token);
      let auth_admin = format!("Bearer {}", admin_issued.token);
      let deploy_body = sonic_rs::json!({ "manifest": { "tenant_id": TENANT_RAW_ID } }).to_string();

      let deploy_reply = send_http(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&auth_tenant),
        &deploy_body,
      )
      .await?;
      assert_eq!(
        deploy_reply.status, 200,
        "deploy body: {}",
        deploy_reply.body
      );
      assert_eq!(*deploy_cnt.borrow(), 1);

      let secret_target =
        format!("/api/v1/worker/secret?tenant_id={TENANT_RAW_ID}&worker_name=app");
      let secret_reply = send_http(addr, "GET", &secret_target, Some(&auth_tenant), "").await?;
      assert_eq!(
        secret_reply.status, 200,
        "secret body: {}",
        secret_reply.body
      );

      let admin_secret = send_http(addr, "GET", &secret_target, Some(&auth_admin), "").await?;
      assert_ne!(admin_secret.status, 401);

      // Removed trigger routes answer 404 even with a valid token.
      for (method, target) in [
        (
          "GET",
          format!("/api/v1/trigger/rule?tenant_id={TENANT_RAW_ID}"),
        ),
        ("POST", String::from("/api/v1/trigger/rule")),
        ("GET", String::from("/api/v1/trigger/error")),
        ("POST", String::from("/api/v1/trigger/emit")),
        ("POST", String::from("/api/v1/trigger/replay")),
      ] {
        let removed_reply = send_http(addr, method, &target, Some(&auth_tenant), "").await?;
        assert_eq!(
          removed_reply.status, 404,
          "removed trigger route {method} {target}"
        );
      }

      // An unauthenticated request never crosses the core boundary and keeps
      // the Bearer challenge header.
      let denied = send_http(addr, "GET", &secret_target, None, "").await?;
      assert_eq!(denied.status, 401);
      assert!(
        denied
          .head
          .to_ascii_lowercase()
          .contains("www-authenticate: bearer"),
        "missing bearer challenge header: {}",
        denied.head
      );

      // Encoded and literal query values decode to the same caller view.
      let encoded_secret = String::from("/api/v1/worker/secret?tenant_id=%37&worker_name=%61pp");
      let encoded_reply = send_http(addr, "GET", &encoded_secret, Some(&auth_tenant), "").await?;
      assert_eq!(encoded_reply.status, secret_reply.status);
      assert_eq!(encoded_reply.body, secret_reply.body);

      let bad_escape = String::from("/api/v1/worker/secret?tenant_id=%ZZ&worker_name=app");
      let bad_reply = send_http(addr, "GET", &bad_escape, Some(&auth_tenant), "").await?;
      assert_eq!(bad_reply.status, 400);

      let foreign_tenant = format!(
        "/api/v1/worker/secret?tenant_id={}&worker_name=app",
        TENANT_RAW_ID + 1
      );
      let foreign_reply = send_http(addr, "GET", &foreign_tenant, Some(&auth_tenant), "").await?;
      assert_eq!(foreign_reply.status, 403);

      stop.trigger();
      let srv_res = timeout(Duration::from_secs(2), srv_handle).await?;
      assert!(srv_res.is_ok(), "unexpected server exit: {srv_res:?}");
      Ok::<(), Box<dyn CoreError>>(())
    }))?;
    Ok(())
  }
}
