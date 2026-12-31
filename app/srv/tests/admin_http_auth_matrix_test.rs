//! `CP1_08` admin HTTP auth matrix: removed routes answer 404, retained `/api/v1/*`
//! routes enforce `adb1` tokens, capability bits, tenant scope, and engine scope.

#![cfg(feature = "role-sql")]

mod admin_http_auth_matrix {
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
  use anydb_srv::{
    admin::{
      MetricsSnapshot,
      http::{AdminState, DeployReply, DeployRx, deploy_channel, serve_with_report_and_usage},
      worker_secret::{
        WorkerSecretCmd, WorkerSecretDeleteResp, WorkerSecretListResp, WorkerSecretRx,
        WorkerSecretUpsertResp, worker_secret_channel,
      },
    },
    server::node_witness::{WitnessCtrlCmd, WitnessCtrlRx, WitnessStatus, witness_ctrl_channel},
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
  const OTHER_TENANT_RAW_ID: u64 = 8;
  const READY_DEADLINE: Duration = Duration::from_secs(5);
  const POLL_STEP: Duration = Duration::from_millis(15);
  const WORKER_SECRET_ENABLED: bool = cfg!(all(feature = "worker_workerd", feature = "role-sql"));

  #[derive(Clone, Copy, PartialEq, Eq)]
  enum RouteClass {
    Worker,
    Cluster,
  }

  struct RouteCase {
    method: &'static str,
    path: String,
    body: String,
    class: RouteClass,
  }

  struct HttpReply {
    status: u16,
    head: String,
  }

  fn free_addr() -> TestResult<SocketAddr> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?)
  }

  fn retained_routes(target_tenant: u64) -> Vec<RouteCase> {
    vec![
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/worker/deploy"),
        body: format!(r#"{{"manifest":{{"tenant_id":{target_tenant}}}}}"#),
        class: RouteClass::Worker,
      },
      RouteCase {
        method: "GET",
        path: format!("/api/v1/worker/secret?tenant_id={target_tenant}&worker_name=app"),
        body: String::new(),
        class: RouteClass::Worker,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/worker/secret"),
        body: format!(
          r#"{{"tenant_id":{target_tenant},"worker_name":"app","secret_key":"API_KEY","secret_value":"secret"}}"#
        ),
        class: RouteClass::Worker,
      },
      RouteCase {
        method: "DELETE",
        path: String::from("/api/v1/worker/secret"),
        body: format!(
          r#"{{"tenant_id":{target_tenant},"worker_name":"app","secret_key":"API_KEY"}}"#
        ),
        class: RouteClass::Worker,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/obj/pool/drain"),
        body: String::from(r#"{"pool_id":1}"#),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "GET",
        path: String::from("/api/v1/obj/pool/rebalance"),
        body: String::new(),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/obj/pool/weight"),
        body: String::from(r#"{"pool_id":1,"weight":1}"#),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/obj/pool/drive"),
        body: String::from(r#"{"endpoint":"127.0.0.1:1","online":true}"#),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/obj/pool/expand/preflight"),
        body: String::from("{}"),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/obj/pool/expand"),
        body: String::from("{}"),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "GET",
        path: String::from("/api/v1/witness/status"),
        body: String::new(),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/witness/add-candidate"),
        body: String::from(r#"{"node_id":2,"addr":"127.0.0.1:19001"}"#),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/witness/begin-reconfig"),
        body: String::from(
          r#"{"voters":[1,2],"candidates":[{"node_id":2,"addr":"127.0.0.1:19001"}]}"#,
        ),
        class: RouteClass::Cluster,
      },
      RouteCase {
        method: "POST",
        path: String::from("/api/v1/point-stats/reset"),
        body: String::new(),
        class: RouteClass::Cluster,
      },
    ]
  }

  fn removed_routes() -> Vec<(&'static str, &'static str, &'static str)> {
    vec![
      ("GET", "/api/v1/trigger/rule", ""),
      ("POST", "/api/v1/trigger/rule", "{}"),
      ("PATCH", "/api/v1/trigger/rule", "{}"),
      ("DELETE", "/api/v1/trigger/rule", ""),
      ("GET", "/api/v1/trigger/error", ""),
      ("POST", "/api/v1/trigger/emit", "{}"),
      ("POST", "/api/v1/trigger/replay", "{}"),
      ("POST", "/api/v1/tls-cert/upsert", "{}"),
      ("POST", "/api/v1/mail/dkim/ensure", "{}"),
      ("GET", "/api/v1/token", ""),
      ("POST", "/api/v1/token", "{}"),
      ("DELETE", "/api/v1/token", ""),
    ]
  }

  async fn raw_http(addr: SocketAddr, req_bytes: Vec<u8>) -> Result<HttpReply, String> {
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
    let (head, _body) = text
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
    })
  }

  async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: &str,
  ) -> Result<HttpReply, String> {
    let mut req = format!(
      "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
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

  async fn serve_deploy_stub(rx: DeployRx) {
    while let Ok(req) = rx.recv().await {
      let _ = req
        .reply
        .send(DeployReply::Ok(String::from("etag-v1")))
        .await;
    }
  }

  async fn serve_witness_stub(rx: WitnessCtrlRx) {
    while let Ok(cmd) = rx.recv().await {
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
        WorkerSecretCmd::Upsert {
          tenant_id,
          worker_name,
          secret_key,
          reply,
          ..
        } => {
          let _ = reply
            .send(Ok(WorkerSecretUpsertResp {
              ok: true,
              tenant_id,
              worker_name,
              secret_key,
              key_ver: 1,
              updated_ms: 1,
            }))
            .await;
        }
        WorkerSecretCmd::Delete {
          tenant_id,
          worker_name,
          secret_key,
          reply,
        } => {
          let _ = reply
            .send(Ok(WorkerSecretDeleteResp {
              ok: true,
              tenant_id,
              worker_name,
              secret_key,
              deleted: true,
            }))
            .await;
        }
      }
    }
  }

  async fn issue_root_token(
    plane: &TenantPlane<MemKvStore>,
    label: &str,
    engine_mask: EngineMask,
    cap_mask: CapMask,
  ) -> TestResult<String> {
    let root = PrincipalId::new(1).ok_or("invalid root principal")?;
    Ok(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: TenantId::ROOT,
          caller_principal_id: root,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(root),
          label,
          engine_mask,
          cap_mask,
          resource_id: None,
          expires_ms: None,
        })
        .await?
        .token,
    )
  }

  async fn issue_tenant_admin_token(
    plane: &TenantPlane<MemKvStore>,
    tenant_id: TenantId,
    label: &str,
  ) -> TestResult<String> {
    let session = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(1).ok_or("invalid principal")?,
      engine_id: EngineId::SYS,
      cap_mask: CapMask::TENANT_ADMIN,
      trigger_ctx: TriggerCtx::default(),
      is_system: true,
    };
    let principal = plane
      .create_principal(&session, label, CapMask::TENANT_ADMIN)
      .await?;
    let principal_id =
      PrincipalId::new(principal.principal_id).ok_or("invalid tenant principal")?;
    Ok(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id,
          caller_principal_id: principal_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(principal_id),
          label,
          engine_mask: EngineMask::ALL,
          cap_mask: CapMask::TENANT_ADMIN,
          resource_id: None,
          expires_ms: None,
        })
        .await?
        .token,
    )
  }

  fn expect_bearer_challenge(reply: &HttpReply, context: &str) {
    assert_eq!(reply.status, 401, "{context}");
    assert!(
      reply
        .head
        .to_ascii_lowercase()
        .contains("www-authenticate: bearer"),
      "missing bearer challenge header for {context}: {}",
      reply.head
    );
  }

  fn assert_worker_secret_status(reply: &HttpReply, context: &str) {
    if WORKER_SECRET_ENABLED {
      assert_eq!(reply.status, 200, "{context}");
    } else {
      assert_eq!(reply.status, 503, "{context}");
    }
  }

  #[test]
  fn admin_http_auth_matrix_removed_404_and_retained_enforcement() -> TestResult {
    let addr = free_addr()?;
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async move {
      let stop = Shutdown::new();
      let (deploy_tx, deploy_rx) = deploy_channel();
      let (witness_tx, witness_rx) = witness_ctrl_channel();
      let (secret_tx, secret_rx) = worker_secret_channel();
      let _deploy_task = spawn_local(serve_deploy_stub(deploy_rx));
      let _witness_task = spawn_local(serve_witness_stub(witness_rx));
      let _secret_task = spawn_local(serve_worker_secret_stub(secret_rx));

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

      let all_caps = CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN);
      let cluster_only = CapMask::from_raw(CAP_CLUSTER_ADMIN);
      let root_cluster = format!(
        "Bearer {}",
        issue_root_token(&plane, "root-cluster", EngineMask::ALL, all_caps).await?
      );
      let root_tenant = format!(
        "Bearer {}",
        issue_root_token(
          &plane,
          "root-tenant",
          EngineMask::ALL,
          CapMask::TENANT_ADMIN
        )
        .await?
      );
      let root_cluster_only = format!(
        "Bearer {}",
        issue_root_token(&plane, "root-cluster-only", EngineMask::ALL, cluster_only).await?
      );
      let root_wrong_engine = format!(
        "Bearer {}",
        issue_root_token(
          &plane,
          "root-wrong-engine",
          EngineMask::from_raw(1_u64 << EngineId::SYS.get()),
          all_caps,
        )
        .await?
      );
      let tenant_admin = format!(
        "Bearer {}",
        issue_tenant_admin_token(&plane, tenant_id, "tenant-7-admin").await?
      );
      let legacy_auth = "Bearer adw1.1.1.legacy-secret";

      let state = AdminState::new(
        Rc::new(RefCell::new(MetricsSnapshot::default())),
        None,
        None,
        None,
      )
      .with_deploy(deploy_tx)
      .with_witness(witness_tx)
      .with_worker_secret(secret_tx)
      .with_auth_plane(plane);
      let srv_stop = stop.clone();
      let srv_handle =
        spawn_local(async move { serve_with_report_and_usage(addr, state, srv_stop).await });

      // Public probes remain unauthenticated.
      for probe_path in ["/metrics", "/healthz", "/livez"] {
        let reply = send_http(addr, "GET", probe_path, None, "").await?;
        assert_eq!(reply.status, 200, "probe {probe_path} must stay public");
      }

      // Removed route groups always answer 404 regardless of credentials.
      for (method, path, body) in removed_routes() {
        for auth in [
          None,
          Some(root_cluster.as_str()),
          Some(tenant_admin.as_str()),
        ] {
          let reply = send_http(addr, method, path, auth, body).await?;
          assert_eq!(
            reply.status, 404,
            "removed route {method} {path} auth={auth:?} must return 404"
          );
        }
      }

      // Anonymous, legacy adw1, wrong capability, and cross-tenant credentials are
      // rejected on every retained route.
      let routes = retained_routes(TENANT_RAW_ID);
      for route in &routes {
        for auth in [None, Some(legacy_auth)] {
          let reply = send_http(addr, route.method, &route.path, auth, &route.body).await?;
          expect_bearer_challenge(&reply, &format!("{} {}", route.method, route.path));
        }

        let denied: Vec<&str> = match route.class {
          RouteClass::Worker => vec![root_cluster_only.as_str()],
          RouteClass::Cluster => vec![root_tenant.as_str(), tenant_admin.as_str()],
        };
        for auth in denied {
          let reply = send_http(addr, route.method, &route.path, Some(auth), &route.body).await?;
          assert_eq!(
            reply.status, 403,
            "wrong-cap or cross-tenant credential must fail on {} {}",
            route.method, route.path
          );
        }

        if route.class == RouteClass::Worker || route.path.starts_with("/api/v1/obj/pool/") {
          let reply = send_http(
            addr,
            route.method,
            &route.path,
            Some(root_wrong_engine.as_str()),
            &route.body,
          )
          .await?;
          assert_eq!(
            reply.status, 403,
            "wrong engine scope must fail on {} {}",
            route.method, route.path
          );
        }
      }

      // Cross-tenant credentials fail closed on the tenant-scoped worker routes.
      for route in retained_routes(OTHER_TENANT_RAW_ID)
        .into_iter()
        .filter(|route| route.class == RouteClass::Worker)
      {
        let reply = send_http(
          addr,
          route.method,
          &route.path,
          Some(&tenant_admin),
          &route.body,
        )
        .await?;
        if route.path.starts_with("/api/v1/worker/secret") && !WORKER_SECRET_ENABLED {
          assert_eq!(
            reply.status, 503,
            "disabled worker secret route {} {}",
            route.method, route.path
          );
        } else {
          assert_eq!(
            reply.status, 403,
            "cross-tenant worker request must fail on {} {}",
            route.method, route.path
          );
        }
      }

      // Authorized credentials pass route auth and reach the handlers.
      for route in &routes {
        let reply = send_http(
          addr,
          route.method,
          &route.path,
          Some(&root_cluster),
          &route.body,
        )
        .await?;
        if route.path.starts_with("/api/v1/worker/secret") {
          assert_worker_secret_status(&reply, &format!("{} {}", route.method, route.path));
        } else if route.class == RouteClass::Cluster && route.path.starts_with("/api/v1/obj/pool/")
        {
          assert!(
            !matches!(reply.status, 401 | 403 | 404),
            "authorized root cluster token must pass {} {}, got {}",
            route.method,
            route.path,
            reply.status
          );
        } else {
          assert_eq!(
            reply.status, 200,
            "authorized root cluster token must pass {} {}",
            route.method, route.path
          );
        }
      }

      // Tenant admins pass the worker routes for their own tenant.
      for route in &routes {
        if route.class != RouteClass::Worker {
          continue;
        }
        let reply = send_http(
          addr,
          route.method,
          &route.path,
          Some(&tenant_admin),
          &route.body,
        )
        .await?;
        if route.path.starts_with("/api/v1/worker/secret") {
          assert_worker_secret_status(&reply, &format!("{} {}", route.method, route.path));
        } else {
          assert_eq!(
            reply.status, 200,
            "tenant admin must pass {} {}",
            route.method, route.path
          );
        }
      }

      // Root tenant admins pass the worker routes for the root tenant.
      let root_routes = retained_routes(TenantId::ROOT.get());
      for route in root_routes
        .iter()
        .filter(|route| route.class == RouteClass::Worker)
      {
        let reply = send_http(
          addr,
          route.method,
          &route.path,
          Some(&root_tenant),
          &route.body,
        )
        .await?;
        if route.path.starts_with("/api/v1/worker/secret") {
          assert_worker_secret_status(&reply, &format!("{} {}", route.method, route.path));
        } else {
          assert_eq!(
            reply.status, 200,
            "root tenant admin must pass {} {}",
            route.method, route.path
          );
        }
      }

      // Cluster-only root admins pass the cluster routes.
      for route in routes
        .iter()
        .filter(|route| route.class == RouteClass::Cluster)
      {
        let reply = send_http(
          addr,
          route.method,
          &route.path,
          Some(&root_cluster_only),
          &route.body,
        )
        .await?;
        if route.path.starts_with("/api/v1/obj/pool/") {
          assert!(
            !matches!(reply.status, 401 | 403 | 404),
            "root cluster credential must pass {} {}, got {}",
            route.method,
            route.path,
            reply.status
          );
        } else {
          assert_eq!(
            reply.status, 200,
            "root cluster credential must pass {} {}",
            route.method, route.path
          );
        }
      }

      stop.trigger();
      let srv_res = timeout(Duration::from_secs(2), srv_handle).await?;
      assert!(srv_res.is_ok(), "unexpected server exit: {srv_res:?}");
      Ok::<(), Box<dyn CoreError>>(())
    }))?;
    Ok(())
  }
}
