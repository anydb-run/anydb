//! Integration tests for `HI1_06` admin HTTP middleware and `AbortToken` shutdown:
//! - pre-auth `BodyLimit` 413 rejection before auth or buffering;
//! - route-differentiated `BearerAuthLayer` enforcement (`ADMIN` vs `DEPLOY` token);
//! - direct `AbortToken` server shutdown with zero `ShutdownFlag` bridge tasks on bind failure.

#![cfg(any(
  feature = "role-sql",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]

use core::{error::Error as CoreError, time::Duration};
use std::{
  cell::RefCell,
  env, fs,
  net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
  path::Path,
  process,
  rc::Rc,
  time::Instant,
};

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_tenant::{ApiTokenIssueReq, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::{
  admin::{
    CoreStatReport, MetricsSnapshot,
    http::{
      AdminState, DeployReply, MAX_ADMIN_BODY_BYTES, deploy_channel, serve_with_report_and_usage,
    },
  },
  server::node_witness::{WitnessCtrlCmd, WitnessStatus, witness_ctrl_channel},
};
use anydb_tenant::TenantPlane;
use hio::{
  Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  tcp::TcpStream,
  yield_now,
};
use hio_chan::{TrySendErr, mpmc};
use hio_exec::{sleep, timeout};
use hio_trait::PathView;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn free_addr() -> TestResult<SocketAddr> {
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?)
}

async fn raw_http_parts(
  addr: SocketAddr,
  req_bytes: Vec<u8>,
) -> Result<(u16, String, String), String> {
  let mut stream = timeout(
    Duration::from_millis(800),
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
      Duration::from_millis(800),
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
    .and_then(|s| s.parse::<u16>().ok())
    .ok_or_else(|| format!("invalid status line: {status_line}"))?;
  Ok((status, head.to_owned(), body.to_owned()))
}

async fn raw_http_until_ready(
  addr: SocketAddr,
  req_bytes: Vec<u8>,
) -> Result<(u16, String, String), String> {
  let deadline = Instant::now() + Duration::from_secs(3);
  loop {
    match raw_http_parts(addr, req_bytes.clone()).await {
      Ok(resp) => return Ok(resp),
      Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(15)).await,
      Err(err) => return Err(err),
    }
  }
}

fn http_req(
  addr: SocketAddr,
  method: &str,
  path: &str,
  auth: Option<&str>,
  content_len: Option<usize>,
  body: &str,
) -> Vec<u8> {
  let len = content_len.unwrap_or(body.len());
  let auth_line = auth
    .map(|v| format!("Authorization: {v}\r\n"))
    .unwrap_or_default();
  format!(
    "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{auth_line}Content-Type: application/json\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n{body}"
  )
  .into_bytes()
}

#[test]
fn hi1_06_admin_preauth_max_body_rejects_oversized_with_413_before_auth() -> TestResult {
  let addr = free_addr()?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let (deploy_tx, deploy_rx) = deploy_channel();
    let (witness_tx, witness_rx) = witness_ctrl_channel();
    let deploy_hits = Rc::new(RefCell::new(0_usize));
    let witness_hits = Rc::new(RefCell::new(0_usize));

    let deploy_hits_w = Rc::clone(&deploy_hits);
    let _deploy_task = spawn_local(async move {
      while let Ok(req) = deploy_rx.recv().await {
        *deploy_hits_w.borrow_mut() += 1;
        let _ = req
          .reply
          .send(DeployReply::Ok(String::from("etag-1")))
          .await;
      }
    });
    let witness_hits_w = Rc::clone(&witness_hits);
    let _witness_task = spawn_local(async move {
      while let Ok(cmd) = witness_rx.recv().await {
        *witness_hits_w.borrow_mut() += 1;
        if let WitnessCtrlCmd::Status { reply } = cmd {
          let _ = reply
            .send(Ok(WitnessStatus {
              self_id: 1,
              local_addr: String::from("127.0.0.1:19000"),
              member_li: vec![1],
              comm_peer_li: vec![1],
              fenced: false,
              committed_slot: Some(1),
              term: 1,
              member_epoch: 0,
              local_addr_li: vec![String::from("127.0.0.1:19000")],
            }))
            .await;
        }
      }
    });

    let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    )
    .with_deploy(deploy_tx)
    .with_witness(witness_tx)
    .with_auth_plane(plane);

    let srv_stop = stop.clone();
    let srv_h =
      spawn_local(async move { serve_with_report_and_usage(addr, state, srv_stop).await });

    let huge = MAX_ADMIN_BODY_BYTES + 1;
    let (code_deploy, ..) = raw_http_until_ready(
      addr,
      http_req(addr, "POST", "/api/v1/worker/deploy", None, Some(huge), ""),
    )
    .await?;
    assert_eq!(code_deploy, 413);

    let (code_cert, ..) = raw_http_parts(
      addr,
      http_req(
        addr,
        "POST",
        "/api/v1/worker/deploy",
        Some("Bearer invalid"),
        Some(huge),
        "",
      ),
    )
    .await?;
    assert_eq!(code_cert, 413);

    let (unauth_code, unauth_head, _) = raw_http_parts(
      addr,
      http_req(addr, "POST", "/api/v1/worker/deploy", None, None, "{}"),
    )
    .await?;
    assert_eq!(unauth_code, 401);
    assert!(
      unauth_head
        .to_ascii_lowercase()
        .contains("www-authenticate: bearer"),
      "missing bearer challenge header: {unauth_head}"
    );
    assert_eq!(*deploy_hits.borrow(), 0);
    assert_eq!(*witness_hits.borrow(), 0);

    stop.trigger();
    let srv_res = timeout(Duration::from_secs(2), srv_h).await?;
    assert!(srv_res.is_ok(), "unexpected server exit: {srv_res:?}");
    Ok(())
  }))
}

async fn run_dual_token_scenario() -> TestResult {
  let addr = free_addr()?;
  let stop = Shutdown::new();
  let (deploy_tx, deploy_rx) = deploy_channel();
  let (witness_tx, witness_rx) = witness_ctrl_channel();

  let deploy_hits = Rc::new(RefCell::new(0_usize));
  let deploy_hits_w = Rc::clone(&deploy_hits);
  let _deploy_task = spawn_local(async move {
    while let Ok(req) = deploy_rx.recv().await {
      *deploy_hits_w.borrow_mut() += 1;
      let _ = req
        .reply
        .send(DeployReply::Ok(String::from("etag-v2")))
        .await;
    }
  });
  let _witness_task = spawn_local(async move {
    while let Ok(cmd) = witness_rx.recv().await {
      if let WitnessCtrlCmd::Status { reply } = cmd {
        let _ = reply
          .send(Ok(WitnessStatus {
            self_id: 1,
            local_addr: String::from("127.0.0.1:19000"),
            member_li: vec![1],
            comm_peer_li: vec![1],
            fenced: false,
            committed_slot: Some(1),
            term: 1,
            member_epoch: 0,
            local_addr_li: vec![String::from("127.0.0.1:19000")],
          }))
          .await;
      }
    }
  });

  let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
  plane.bootstrap_root(EngineMask::ALL).await?;
  let root_principal = PrincipalId::new(1).ok_or("invalid root principal")?;
  let deploy_token = plane
    .issue_api_token(ApiTokenIssueReq {
      tenant_id: TenantId::ROOT,
      caller_principal_id: root_principal,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      principal_id: Some(root_principal),
      label: "deploy",
      engine_mask: EngineMask::from_raw(1_u64 << EngineId::WORKER.get()),
      cap_mask: CapMask::TENANT_ADMIN,
      resource_id: None,
      expires_ms: None,
    })
    .await?
    .token;
  let admin_token = plane
    .issue_api_token(ApiTokenIssueReq {
      tenant_id: TenantId::ROOT,
      caller_principal_id: root_principal,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      principal_id: Some(root_principal),
      label: "admin",
      engine_mask: EngineMask::from_raw(
        (1_u64 << EngineId::SYS.get())
          | (1_u64 << EngineId::WORKER.get())
          | (1_u64 << EngineId::MAIL.get()),
      ),
      cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN),
      resource_id: None,
      expires_ms: None,
    })
    .await?
    .token;
  let state = AdminState::new(
    Rc::new(RefCell::new(MetricsSnapshot::default())),
    None,
    None,
    None,
  )
  .with_deploy(deploy_tx)
  .with_witness(witness_tx)
  .with_auth_plane(plane);

  let srv_stop = stop.clone();
  let srv_h = spawn_local(async move { serve_with_report_and_usage(addr, state, srv_stop).await });

  for path in ["/healthz", "/livez", "/metrics"] {
    let (code, ..) =
      raw_http_until_ready(addr, http_req(addr, "GET", path, None, None, "")).await?;
    assert_eq!(code, 200, "public probe {path} failed");
  }

  let admin_auth = format!("Bearer {admin_token}");
  let deploy_auth = format!("Bearer {deploy_token}");
  // Deploy endpoint accepts both ADMIN_TOKEN and DEPLOY_TOKEN equivalents.
  let (deploy_by_dep, ..) = raw_http_parts(
    addr,
    http_req(
      addr,
      "POST",
      "/api/v1/worker/deploy",
      Some(&deploy_auth),
      None,
      r#"{"manifest":{"tenant_id":1},"script":"demo"}"#,
    ),
  )
  .await?;
  assert_eq!(deploy_by_dep, 200);

  let (deploy_by_adm, ..) = raw_http_parts(
    addr,
    http_req(
      addr,
      "POST",
      "/api/v1/worker/deploy",
      Some(&admin_auth),
      None,
      r#"{"manifest":{"tenant_id":1},"script":"demo"}"#,
    ),
  )
  .await?;
  assert_eq!(deploy_by_adm, 200);
  assert_eq!(*deploy_hits.borrow(), 2);

  // Admin-only routes reject the deploy-scoped token with 403.
  for (method, path, body) in [("GET", "/api/v1/witness/status", "")] {
    let (dep_code, ..) = raw_http_parts(
      addr,
      http_req(addr, method, path, Some(&deploy_auth), None, body),
    )
    .await?;
    assert_eq!(dep_code, 403, "deploy token must fail on {path}");
  }

  // Removed HTTP routes answer 404 regardless of credentials.
  for (method, path, body) in [
    ("POST", "/api/v1/tls-cert/upsert", "{}"),
    ("POST", "/api/v1/mail/dkim/ensure", "{}"),
    ("GET", "/api/v1/trigger/rule?tenant_id=1", ""),
    ("GET", "/api/v1/token", ""),
  ] {
    for auth in [Some(deploy_auth.as_str()), Some(admin_auth.as_str()), None] {
      let (code, ..) = raw_http_parts(addr, http_req(addr, method, path, auth, None, body)).await?;
      assert_eq!(code, 404, "removed route {method} {path} must return 404");
    }
  }

  let (witness_adm, ..) = raw_http_parts(
    addr,
    http_req(
      addr,
      "GET",
      "/api/v1/witness/status",
      Some(&admin_auth),
      None,
      "",
    ),
  )
  .await?;
  assert_eq!(witness_adm, 200);

  let (reset_no_auth, ..) = raw_http_parts(
    addr,
    http_req(addr, "POST", "/api/v1/point-stats/reset", None, None, ""),
  )
  .await?;
  assert_eq!(reset_no_auth, 401);

  let legacy_auth = "Bearer adw1.1.1.legacy-secret";
  let (reset_legacy, ..) = raw_http_parts(
    addr,
    http_req(
      addr,
      "POST",
      "/api/v1/point-stats/reset",
      Some(legacy_auth),
      None,
      "",
    ),
  )
  .await?;
  assert_eq!(reset_legacy, 401);
  let (deploy_legacy, ..) = raw_http_parts(
    addr,
    http_req(
      addr,
      "POST",
      "/api/v1/worker/deploy",
      Some(legacy_auth),
      None,
      r#"{"manifest":{"tenant_id":1},"script":"legacy"}"#,
    ),
  )
  .await?;
  assert_eq!(deploy_legacy, 401);

  let (reset_adm, ..) = raw_http_parts(
    addr,
    http_req(
      addr,
      "POST",
      "/api/v1/point-stats/reset",
      Some(&admin_auth),
      None,
      "",
    ),
  )
  .await?;
  assert_eq!(reset_adm, 200);

  stop.trigger();
  let srv_res = timeout(Duration::from_secs(2), srv_h).await?;
  assert!(srv_res.is_ok(), "unexpected server exit: {srv_res:?}");
  Ok(())
}

fn run_hi1_06_child(mode: &str) -> TestResult {
  let done_path = env::var("ANYDB_HI1_06_DONE")?;
  let rt = Runtime::new()?;
  let res = rt.block_on(Box::pin(async move {
    match mode {
      "dual" => run_dual_token_scenario().await,
      other => Err(format!("unknown child mode: {other}").into()),
    }
  }));
  let status = match &res {
    Ok(()) => String::from("ok"),
    Err(err) => format!("err: {err}"),
  };
  let _ = fs::write(&done_path, status);
  res
}

async fn spawn_hi1_06_child(exe: &Path, mode: &str) -> TestResult<String> {
  let done_file = env::temp_dir().join(format!("anydb_hi1_06_{mode}_{}.done", process::id()));
  let _ = fs::remove_file(&done_file);
  let arg_li = [
    PathView::new(b"--exact"),
    PathView::new(b"hi1_06_admin_dual_token_route_diff_and_reset_optional_auth"),
  ];
  let env_li = [
    (
      PathView::new(b"ANYDB_HI1_06_CHILD"),
      PathView::new(mode.as_bytes()),
    ),
    (
      PathView::new(b"ANYDB_HI1_06_DONE"),
      PathView::from(done_file.as_path()),
    ),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver().proc_spawn(PathView::from(exe), &opt, &[])?;

  let mut outcome = None;
  for _ in 0..400 {
    if let Ok(raw) = fs::read_to_string(&done_file) {
      outcome = Some(raw);
      break;
    }
    sleep(Duration::from_millis(25)).await;
  }
  if outcome.is_none() {
    let _ = current_driver().proc_kill(child.pid, ProcSignal::Kill);
  }
  let _ = fs::remove_file(&done_file);
  assert_eq!(
    outcome.as_deref(),
    Some("ok"),
    "child mode={mode} outcome={outcome:?}"
  );
  Ok(outcome.unwrap_or_default())
}

#[test]
fn hi1_06_admin_dual_token_route_diff_and_reset_optional_auth() -> TestResult {
  if let Ok(mode) = env::var("ANYDB_HI1_06_CHILD") {
    let status = run_hi1_06_child(mode.as_str());
    assert!(status.is_ok(), "child mode={mode} failed: {status:?}");
    return status;
  }

  let exe = env::current_exe()?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    assert_eq!(spawn_hi1_06_child(&exe, "dual").await?, "ok");
    Ok(())
  }))
}

#[test]
fn hi1_06_admin_bind_failure_leaks_zero_tasks() -> TestResult {
  let occupied = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let addr = occupied.local_addr()?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let (report_tx, report_rx) = mpmc::bounded_async(1);
    let state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      Some(report_rx),
    );

    let res = serve_with_report_and_usage(addr, state, stop).await;
    assert!(res.is_err(), "expected bind on occupied address to fail");

    // Bind failure drops `state` with its `report_rx` and spawns no consumer.
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(
      report_tx.is_closed(),
      "report channel stayed open after bind failure"
    );
    let send = report_tx.try_send(CoreStatReport {
      core_idx: 0,
      ready: true,
      ..CoreStatReport::default()
    });
    assert!(
      matches!(send, Err(TrySendErr::Closed(_))),
      "expected closed send after bind failure"
    );
    drop(occupied);
    Ok(())
  }))
}
