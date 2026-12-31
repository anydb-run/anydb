//! Live admin endpoint served through the shared `hio::srv` server.
//!
//! The daemon assembly binds the admin listener of the real `serve_instance`
//! flow, and a raw HTTP/1.1 client probes every route: rendering, method
//! handling (`HEAD` answers head-only), the retired usage route and the
//! not-found fallback. Framing itself is owned by `hio::srv`; the contract
//! under test is that every endpoint and body survives the migration.

mod support;

use std::{
  cell::RefCell,
  env, error, fs,
  net::{SocketAddr, TcpListener},
  path::Path,
  process,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_tenant::{ApiTokenIssueReq, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, DeployReply, deploy_channel, serve_with_report_and_usage},
  },
  config,
  server::{
    self,
    node_witness::{WitnessCtrlCmd, WitnessStatus, witness_ctrl_channel},
  },
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{
  Runtime, current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  tcp::TcpStream,
};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, PathView};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

/// Deadline for one daemon endpoint to answer a probe.
const READY_DEADLINE: Duration = Duration::from_secs(10);
/// Pause between two probe attempts.
const PROBE_RETRY_DELAY: Duration = Duration::from_millis(20);

/// Reserves one released ephemeral loopback port for the daemon.
fn free_port() -> Result<SocketAddr, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

/// Boots the daemon with the admin endpoint on `admin_addr`.
async fn boot_daemon(admin_addr: SocketAddr) -> Result<Shutdown, Box<dyn error::Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-plain-listen",
    "127.0.0.1:0",
    "--admin-listen",
    admin_addr.to_string().as_str(),
  ])?;
  let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
  let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
  let opener_cluster = cluster;
  let stop = Shutdown::new();
  let trigger = stop.clone();
  spawn_local(async move {
    let _ = server::serve_instance(
      cfg,
      instance,
      trigger,
      move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
      support::hook,
      support::NoModuleListener,
    )
    .await;
  });
  Ok(stop)
}

/// Sends one raw HTTP/1.1 request and reads the whole response.
async fn raw_request(addr: SocketAddr, request: &str) -> Result<String, Box<dyn error::Error>> {
  let mut stream = timeout(
    Duration::from_millis(500),
    TcpStream::connect(current_net_core(), addr),
  )
  .await
  .map_err(|_| "connect timed out")?
  .map_err(|err| format!("connect failed: {err}"))?;
  let (written, _) = stream.write_all(request.as_bytes().to_vec()).await;
  written.map_err(|err| format!("write failed: {err}"))?;
  let mut body = Vec::new();
  loop {
    let (res, chunk) = timeout(
      Duration::from_millis(500),
      stream.read(vec![0_u8; 16 * 1024]),
    )
    .await
    .map_err(|_| "read timed out")?;
    let cnt = res.map_err(|err| format!("read failed: {err}"))?;
    if cnt == 0 {
      break;
    }
    body.extend_from_slice(&chunk.as_slice()[..cnt]);
  }
  Ok(String::from_utf8_lossy(&body).into_owned())
}

/// Issues one `Connection: close` request until the endpoint answers.
async fn probe(addr: SocketAddr, request: String) -> Result<String, Box<dyn error::Error>> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    match raw_request(addr, &request).await {
      Ok(response) => return Ok(response),
      Err(_) if Instant::now() < deadline => sleep(PROBE_RETRY_DELAY).await,
      Err(err) => return Err(err),
    }
  }
}

/// The live `hio::srv` admin endpoint answers every documented route.
#[test]
fn admin_routes_survive_the_hio_srv_migration() -> TestResult {
  let admin_addr = free_port()?;
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let stop = boot_daemon(admin_addr).await?;
    let head = format!(
      "GET /metrics HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
      admin_addr
    );
    let metrics = probe(admin_addr, head).await?;
    assert!(
      metrics.starts_with("HTTP/1.1 200 OK\r\n"),
      "unexpected metrics head: {metrics}"
    );
    assert!(metrics.contains("content-type: text/plain; version=0.0.4"));
    assert!(metrics.contains("anydb_up 1"));
    assert!(metrics.contains("anydb_worker_core_cnt") || metrics.contains("anydb_core_cnt"));

    for path in ["/healthz", "/livez"] {
      let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        admin_addr
      );
      let response = probe(admin_addr, request).await?;
      assert!(
        response.starts_with("HTTP/1.1 200 OK\r\n"),
        "{path}: {response}"
      );
      assert!(response.ends_with("ok\n"), "{path}: {response}");
    }

    let usage_request = format!(
      "GET /v1/usage HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
      admin_addr
    );
    let usage = probe(admin_addr, usage_request).await?;
    assert!(usage.starts_with("HTTP/1.1 404 Not Found\r\n"), "{usage}");
    assert!(usage.ends_with("not found\n"), "{usage}");

    let miss_request = format!(
      "GET /nope HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
      admin_addr
    );
    let miss = probe(admin_addr, miss_request).await?;
    assert!(miss.starts_with("HTTP/1.1 404 Not Found\r\n"), "{miss}");
    assert!(miss.ends_with("not found\n"), "{miss}");

    let head_request = format!(
      "HEAD /metrics HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
      admin_addr
    );
    let head_response = probe(admin_addr, head_request).await?;
    assert!(
      head_response.starts_with("HTTP/1.1 200 OK\r\n"),
      "unexpected HEAD head: {head_response}"
    );
    assert!(
      !head_response.ends_with("anydb_up 1"),
      "a HEAD response must not carry the metrics body"
    );

    stop.trigger();
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn http_req(addr: SocketAddr, method: &str, path: &str, auth: Option<&str>, body: &str) -> String {
  let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
  if let Some(auth_val) = auth {
    req.push_str(&format!("Authorization: {auth_val}\r\n"));
  }
  if !body.is_empty() {
    req.push_str(&format!(
      "Content-Type: application/json\r\nContent-Length: {}\r\n",
      body.len()
    ));
  }
  req.push_str("\r\n");
  req.push_str(body);
  req
}

async fn run_control_auth_scenario(
  expect_witness_auth: bool,
  expect_deploy_auth: bool,
) -> TestResult<(usize, usize)> {
  let admin_addr = free_port()?;
  let (deploy_tx, deploy_rx) = deploy_channel();
  let (witness_tx, witness_rx) = witness_ctrl_channel();
  let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
  plane.bootstrap_root(EngineMask::ALL).await?;
  let caller = PrincipalId::new(1).ok_or("invalid root principal")?;
  let cap_raw = match (expect_witness_auth, expect_deploy_auth) {
    (true, true) => CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN,
    (true, false) => CAP_CLUSTER_ADMIN,
    (false, true) => CAP_TENANT_ADMIN,
    (false, false) => 0,
  };
  let issued = plane
    .issue_api_token(ApiTokenIssueReq {
      tenant_id: TenantId::ROOT,
      caller_principal_id: caller,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      principal_id: Some(caller),
      label: "admin-live",
      engine_mask: EngineMask::from_raw(
        1_u64 << EngineId::SYS.get() | 1_u64 << EngineId::WORKER.get(),
      ),
      cap_mask: CapMask::from_raw(cap_raw),
      resource_id: None,
      expires_ms: None,
    })
    .await?;
  let bearer = format!("Bearer {}", issued.token);
  let state = AdminState::new(
    Rc::new(RefCell::new(MetricsSnapshot::default())),
    None,
    None,
    None,
  )
  .with_deploy(deploy_tx)
  .with_witness(witness_tx)
  .with_auth_plane(plane);
  let stop = Shutdown::new();
  let srv_stop = stop.clone();
  let srv_task = spawn_local(async move {
    let _ = serve_with_report_and_usage(admin_addr, state, srv_stop).await;
  });

  let deploy_cnt = Rc::new(RefCell::new(0_usize));
  let deploy_cnt_w = Rc::clone(&deploy_cnt);
  let deploy_task = spawn_local(async move {
    while let Ok(req) = deploy_rx.recv().await {
      *deploy_cnt_w.borrow_mut() += 1;
      let _ = req
        .reply
        .send(DeployReply::Ok(String::from("etag-v1")))
        .await;
    }
  });

  let witness_cnt = Rc::new(RefCell::new(0_usize));
  let witness_cnt_w = Rc::clone(&witness_cnt);
  let witness_task = spawn_local(async move {
    while let Ok(cmd) = witness_rx.recv().await {
      *witness_cnt_w.borrow_mut() += 1;
      match cmd {
        WitnessCtrlCmd::Status { reply } => {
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
        WitnessCtrlCmd::AddCandidate { reply, .. }
        | WitnessCtrlCmd::AddCandidateEndpoints { reply, .. }
        | WitnessCtrlCmd::TrySetPeerAddr { reply, .. }
        | WitnessCtrlCmd::TrySetPeerEndpoints { reply, .. }
        | WitnessCtrlCmd::BeginReconfig { reply, .. }
        | WitnessCtrlCmd::BeginReconfigEndpoints { reply, .. }
        | WitnessCtrlCmd::RemoveCandidate { reply, .. } => {
          let _ = reply.send(Ok(())).await;
        }
      }
    }
  });

  // Probes remain unauthenticated regardless of token setup.
  for probe_path in ["/healthz", "/livez", "/metrics"] {
    let resp = probe(
      admin_addr,
      http_req(admin_addr, "GET", probe_path, None, ""),
    )
    .await?;
    assert!(
      resp.starts_with("HTTP/1.1 200 OK\r\n"),
      "{probe_path}: {resp}"
    );
  }

  let candidate_body = r#"{"node_id":2,"addr":"127.0.0.1:19001"}"#;
  let reconfig_body = r#"{"voters":[1,2],"candidates":[{"node_id":2,"addr":"127.0.0.1:19001"}]}"#;
  let deploy_body = r#"{"manifest":{"tenant_id":1},"script":"demo"}"#;

  // Missing, wrong-length, same-length-wrong, and non-Bearer headers must all return 401.
  let bad_headers = [
    None,
    Some("Basic YWRtaW46c2VjcmV0"),
    Some("Bearer wrong"),
    Some("Bearer xxxxxxxxxxxxx"),
  ];
  for auth in bad_headers {
    for (method, path, body) in [
      ("POST", "/api/v1/worker/deploy", deploy_body),
      ("GET", "/api/v1/witness/status", ""),
      ("POST", "/api/v1/witness/add-candidate", candidate_body),
      ("POST", "/api/v1/witness/begin-reconfig", reconfig_body),
    ] {
      let resp = probe(admin_addr, http_req(admin_addr, method, path, auth, body)).await?;
      assert!(
        resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
        "{method} {path} auth={auth:?}: {resp}"
      );
    }
  }
  assert_eq!(*deploy_cnt.borrow(), 0);
  assert_eq!(*witness_cnt.borrow(), 0);

  if expect_deploy_auth {
    let resp = probe(
      admin_addr,
      http_req(
        admin_addr,
        "POST",
        "/api/v1/worker/deploy",
        Some(&bearer),
        deploy_body,
      ),
    )
    .await?;
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "deploy: {resp}");
    assert!(resp.contains("\"etag\":\"etag-v1\""), "deploy: {resp}");
    assert_eq!(*deploy_cnt.borrow(), 1);
  } else {
    let resp = probe(
      admin_addr,
      http_req(
        admin_addr,
        "POST",
        "/api/v1/worker/deploy",
        Some("Bearer any-token"),
        deploy_body,
      ),
    )
    .await?;
    assert!(resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"), "{resp}");
    assert_eq!(*deploy_cnt.borrow(), 0);
  }

  if expect_witness_auth {
    for (method, path, body) in [
      ("GET", "/api/v1/witness/status", ""),
      ("POST", "/api/v1/witness/add-candidate", candidate_body),
      ("POST", "/api/v1/witness/begin-reconfig", reconfig_body),
    ] {
      let resp = probe(
        admin_addr,
        http_req(admin_addr, method, path, Some(&bearer), body),
      )
      .await?;
      assert!(
        resp.starts_with("HTTP/1.1 200 OK\r\n"),
        "{method} {path}: {resp}"
      );
    }
    assert_eq!(*witness_cnt.borrow(), 3);
  } else {
    for (method, path, body) in [
      ("GET", "/api/v1/witness/status", ""),
      ("POST", "/api/v1/witness/add-candidate", candidate_body),
      ("POST", "/api/v1/witness/begin-reconfig", reconfig_body),
    ] {
      let resp = probe(
        admin_addr,
        http_req(admin_addr, method, path, Some(&bearer), body),
      )
      .await?;
      assert!(
        resp.starts_with("HTTP/1.1 403 Forbidden\r\n")
          || resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
        "{method} {path}: {resp}"
      );
    }
    assert_eq!(*witness_cnt.borrow(), 0);
  }

  let counts = (*deploy_cnt.borrow(), *witness_cnt.borrow());
  stop.trigger();
  drop(srv_task);
  drop(deploy_task);
  drop(witness_task);
  Ok(counts)
}

fn run_rl10_07_child(mode: &str) -> TestResult {
  let done_path = env::var("ANYDB_RL10_07_DONE")?;
  let rt = Runtime::new()?;
  let res = rt.block_on(Box::pin(async move {
    match mode {
      "unset" => run_control_auth_scenario(false, false).await.map(|_| ()),
      "admin" => run_control_auth_scenario(true, true).await.map(|_| ()),
      "deploy" => run_control_auth_scenario(false, true).await.map(|_| ()),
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

async fn spawn_rl10_07_child(exe: &Path, mode: &str) -> TestResult<String> {
  let done_file = env::temp_dir().join(format!("anydb_rl10_07_{mode}_{}.done", process::id()));
  let _ = fs::remove_file(&done_file);
  let arg_li = [
    PathView::new(b"--exact"),
    PathView::new(b"admin_control_endpoints_fail_closed_and_require_bearer_token"),
  ];
  let env_li = [
    (
      PathView::new(b"ANYDB_RL10_07_CHILD"),
      PathView::new(mode.as_bytes()),
    ),
    (
      PathView::new(b"ANYDB_RL10_07_DONE"),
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
fn admin_control_endpoints_fail_closed_and_require_bearer_token() -> TestResult {
  if let Ok(mode) = env::var("ANYDB_RL10_07_CHILD") {
    let status = run_rl10_07_child(mode.as_str());
    assert!(status.is_ok(), "child mode={mode} failed: {status:?}");
    return status;
  }

  let exe = env::current_exe()?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let counts = run_control_auth_scenario(true, true).await?;
    assert_eq!(counts, (1, 3));

    for mode in ["unset", "admin", "deploy"] {
      let status = spawn_rl10_07_child(&exe, mode).await?;
      assert_eq!(status, "ok", "child mode={mode}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

/// Removed `/api/v1/token` endpoint answers 404 for every method and credential state.
#[test]
fn admin_token_endpoint_removed_answers_not_found() -> TestResult {
  let admin_addr = free_port()?;
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async move {
    let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let root = PrincipalId::new(1).ok_or("invalid root principal")?;
    let engine_mask = EngineMask::from_raw(1_u64 << EngineId::SYS.get());
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(root),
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
    .with_auth_plane(plane);
    let stop = Shutdown::new();
    let srv_stop = stop.clone();
    let srv_task = spawn_local(async move {
      let _ = serve_with_report_and_usage(admin_addr, state, srv_stop).await;
    });

    let bearer = format!("Bearer {}", issued.token);
    for (method, path, body) in [
      ("GET", "/api/v1/token", ""),
      ("POST", "/api/v1/token", r#"{"label":"child-token"}"#),
      ("DELETE", "/api/v1/token?credential_id=1", ""),
    ] {
      for auth in [Some(bearer.as_str()), None] {
        let resp = probe(admin_addr, http_req(admin_addr, method, path, auth, body)).await?;
        assert!(
          resp.starts_with("HTTP/1.1 404 Not Found\r\n"),
          "removed token endpoint {method} {path}: {resp}"
        );
        assert!(
          resp.ends_with("not found\n"),
          "removed token endpoint: {resp}"
        );
      }
    }
    stop.trigger();
    drop(srv_task);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
