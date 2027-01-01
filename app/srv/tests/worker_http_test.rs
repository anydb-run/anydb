//! Unit and integration tests for the Worker HTTP `fetch` data-plane listener (`/w/<tenant_id>/<module>[/...]`),
//! configuration resolution (`worker.nt` `listen` / CLI), and strict isolation from the admin control plane.
#![cfg(feature = "worker_workerd")]

use core::{cell::RefCell, time::Duration};
use std::{
  env, error, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener},
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_spi_worker::{HeaderItem, WorkerMethod, WorkerRes};
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, serve_with_report_and_usage},
  },
  config::{ConfReloadGuard, build_cfg_from_dir_with_mask, configure_cmd},
  role::CompiledRoleMask,
  service::worker_http::{
    WorkerFetchRoute, WorkerRouteErr, bind_worker_http, parse_worker_fetch_route,
  },
  worker_runtime::fetch_channel,
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::AsyncReadRent;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

fn free_loopback_addr() -> TestResult<SocketAddr> {
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?)
}

fn temp_conf_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_worker_http_{tag}_{}_{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

struct HttpResp {
  status: u16,
  head: String,
  body: String,
}

async fn send_raw_http(addr: SocketAddr, raw_req: &str) -> Result<HttpResp, String> {
  let mut stream = None;
  for _ in 0..40 {
    match TcpStream::connect(current_net_core(), addr).await {
      Ok(conn) => {
        stream = Some(conn);
        break;
      }
      Err(_) => sleep(Duration::from_millis(15)).await,
    }
  }
  let mut conn = stream.ok_or_else(|| format!("http connect to {addr} timed out"))?;
  conn
    .write_all(raw_req.as_bytes().to_vec())
    .await
    .0
    .map_err(|err| format!("http write failed: {err}"))?;

  let mut raw = Vec::new();
  let mut buf = vec![0_u8; 4096];
  loop {
    let (res, next) = timeout(PROBE_TIMEOUT, conn.read(buf))
      .await
      .map_err(|_| String::from("http read timed out"))?;
    buf = next;
    let n = res.map_err(|err| format!("http read failed: {err}"))?;
    if n == 0 {
      break;
    }
    raw.extend_from_slice(&buf[..n]);
  }
  let text = String::from_utf8(raw).map_err(|err| format!("http response utf8: {err}"))?;
  let (head, body) = text
    .split_once("\r\n\r\n")
    .ok_or_else(|| format!("malformed http response: {text}"))?;
  let status_line = head.lines().next().unwrap_or_default();
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|code| code.parse::<u16>().ok())
    .ok_or_else(|| format!("missing status code in `{status_line}`"))?;
  Ok(HttpResp {
    status,
    head: head.to_owned(),
    body: body.to_owned(),
  })
}

async fn http_get(addr: SocketAddr, target: &str) -> Result<HttpResp, String> {
  let req = format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  send_raw_http(addr, &req).await
}

async fn http_post(
  addr: SocketAddr,
  target: &str,
  extra_headers: &str,
  body: &str,
) -> Result<HttpResp, String> {
  let req = format!(
    "POST {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n{body}",
    body.len()
  );
  send_raw_http(addr, &req).await
}

#[test]
fn worker_http_route_parser_handles_valid_and_rejected_paths() {
  assert_eq!(
    parse_worker_fetch_route("/w/7/ops"),
    Ok(WorkerFetchRoute {
      tenant_id: 7,
      module: "ops",
      sub_path: "/",
    })
  );
  assert_eq!(
    parse_worker_fetch_route("/w/7/ops/"),
    Ok(WorkerFetchRoute {
      tenant_id: 7,
      module: "ops",
      sub_path: "/",
    })
  );
  assert_eq!(
    parse_worker_fetch_route("/w/42/my-worker/v1/items"),
    Ok(WorkerFetchRoute {
      tenant_id: 42,
      module: "my-worker",
      sub_path: "/v1/items",
    })
  );

  for control_path in [
    "/",
    "/metrics",
    "/healthz",
    "/livez",
    "/api/v1/worker/deploy",
    "/api/v1/worker/secret",
    "/api/v1/witness/status",
    "/w",
    "/w/",
    "/w/7",
    "/w/7/",
  ] {
    assert_eq!(
      parse_worker_fetch_route(control_path),
      Err(WorkerRouteErr::NotFound),
      "unexpected parse result for `{control_path}`"
    );
  }

  for bad_path in [
    "/w/0/ops",
    "/w/abc/ops",
    "/w/-1/ops",
    "/w//ops",
    "/w/7/..",
    "/w/7/.",
    "/w/7//sub",
  ] {
    assert!(
      matches!(
        parse_worker_fetch_route(bad_path),
        Err(WorkerRouteErr::BadRequest(_))
      ),
      "expected BadRequest for `{bad_path}`"
    );
  }
}

#[test]
fn worker_nt_listen_config_cli_and_port_conflict_validation() -> TestResult {
  let dir = temp_conf_dir("cfg");
  fs::create_dir_all(&dir)?;
  let data_dir = dir.join("data");
  let admin_port = free_loopback_addr()?.port();
  let worker_port = free_loopback_addr()?.port();
  let cli_port = free_loopback_addr()?.port();
  let mask = CompiledRoleMask::current();

  fs::write(
    dir.join("node.nt"),
    format!(
      "node_id: 1\ndata_dir: {}\nadmin_listen: 127.0.0.1:{admin_port}\npg_enabled: false\n",
      data_dir.display()
    ),
  )?;
  fs::write(dir.join("pg.nt"), "enabled: false\n")?;

  // Without `listen`, `worker_http_listen` remains `None`.
  fs::write(dir.join("worker.nt"), "enabled: true\n")?;
  let base_matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let cfg_none = build_cfg_from_dir_with_mask(&base_matches, &dir, mask)?;
  assert_eq!(cfg_none.node.worker_http_listen, None);

  // `worker.nt` `listen` resolves cleanly.
  fs::write(
    dir.join("worker.nt"),
    format!("enabled: true\nlisten: 127.0.0.1:{worker_port}\n"),
  )?;
  let cfg_nt = build_cfg_from_dir_with_mask(&base_matches, &dir, mask)?;
  assert_eq!(
    cfg_nt.node.worker_http_listen,
    Some(SocketAddr::new(
      IpAddr::V4(Ipv4Addr::LOCALHOST),
      worker_port
    ))
  );

  // CLI `--worker-http-listen` overrides `worker.nt` `listen`.
  let cli_matches = configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--worker-http-listen",
    &format!("127.0.0.1:{cli_port}"),
  ])?;
  let cfg_cli = build_cfg_from_dir_with_mask(&cli_matches, &dir, mask)?;
  assert_eq!(
    cfg_cli.node.worker_http_listen,
    Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), cli_port))
  );

  // Disabled `worker.nt` ignores `listen` rather than validating it.
  fs::write(
    dir.join("worker.nt"),
    "enabled: false\nlisten: not-an-addr\n",
  )?;
  let cfg_off = build_cfg_from_dir_with_mask(&base_matches, &dir, mask)?;
  assert_eq!(cfg_off.node.worker_http_listen, None);

  // SIGHUP reload guard rejects changing `worker.nt` `listen`.
  fs::write(
    dir.join("worker.nt"),
    format!("enabled: true\nlisten: 127.0.0.1:{worker_port}\n"),
  )?;
  let guard = ConfReloadGuard::capture(dir.clone(), Vec::new(), mask)?;
  fs::write(
    dir.join("worker.nt"),
    format!("enabled: true\nlisten: 127.0.0.1:{cli_port}\n"),
  )?;
  let reload_err = guard
    .validate_reload()
    .err()
    .ok_or("worker.listen change must fail reload validation")?;
  assert!(reload_err.contains("worker.listen"), "{reload_err}");

  // `worker.nt` `listen` colliding with `admin_listen` must fail closed.
  fs::write(
    dir.join("worker.nt"),
    format!("enabled: true\nlisten: 127.0.0.1:{admin_port}\n"),
  )?;
  let conflict = build_cfg_from_dir_with_mask(&base_matches, &dir, mask);
  let _ = fs::remove_dir_all(&dir);
  assert!(
    conflict.is_err(),
    "worker.nt listen colliding with admin_listen must fail closed"
  );
  Ok(())
}

#[test]
fn worker_http_forwards_fetch_and_isolates_admin_routes() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (fetch_tx, fetch_rx) = fetch_channel();
    let worker_listener = bind_worker_http(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      fetch_tx,
      5_000,
      &stop,
      None,
    )?;
    let worker_addr = worker_listener.local_addr();
    let worker_http_handle = worker_listener.spawn();

    let rx_handle = spawn_local(async move {
      while let Ok(req) = fetch_rx.recv().await {
        let method = req.req.method;
        let url = req.req.url;
        let hdr = req
          .req
          .header_li
          .iter()
          .find(|item| item.name.eq_ignore_ascii_case("x-test"))
          .map(|item| item.val.to_string())
          .unwrap_or_default();
        let body_str = String::from_utf8_lossy(&req.req.body).into_owned();
        let out = format!(
          "tid={} mod={} method={} url={} hdr={} body={}",
          req.tenant_id,
          req.module,
          method.as_str(),
          url,
          hdr,
          body_str
        );
        let _ = req.reply.send(Ok(WorkerRes {
          status: 201,
          header_li: vec![HeaderItem::new("x-worker", "hit")],
          body: out.into_bytes(),
        }));
      }
    });

    let admin_addr = free_loopback_addr()?;
    let admin_stop = stop.clone();
    let admin_state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    );
    let admin_handle = spawn_local(async move {
      let _ = serve_with_report_and_usage(admin_addr, admin_state, admin_stop).await;
    });

    let post_ok = http_post(worker_addr, "/w/7/ops/hello?a=1", "X-Test: yes\r\n", "ping")
      .await
      .map_err(|err| format!("POST /w/7/ops/hello failed: {err}"))?;
    assert_eq!(post_ok.status, 201);
    assert!(post_ok.head.to_ascii_lowercase().contains("x-worker: hit"));
    assert_eq!(
      post_ok.body,
      format!(
        "tid=7 mod=ops method={} url=http://localhost/hello?a=1 hdr=yes body=ping",
        WorkerMethod::Post.as_str()
      )
    );

    // Invalid tenant or module segments reject with 400.
    for bad in ["/w/0/ops", "/w/abc/ops", "/w/7/.."] {
      let resp = http_get(worker_addr, bad)
        .await
        .map_err(|err| format!("GET {bad}: {err}"))?;
      assert_eq!(resp.status, 400, "expected 400 for `{bad}`");
    }

    // Strict isolation: control-plane paths return 404 on worker HTTP listener,
    // and `/w/...` returns 404 on the admin listener.
    for admin_path in [
      "/",
      "/metrics",
      "/healthz",
      "/livez",
      "/api/v1/worker/deploy",
      "/api/v1/worker/secret",
    ] {
      let resp = http_get(worker_addr, admin_path)
        .await
        .map_err(|err| format!("GET worker {admin_path}: {err}"))?;
      assert_eq!(resp.status, 404, "worker port leaked `{admin_path}`");
    }
    assert_eq!(
      http_get(admin_addr, "/healthz")
        .await
        .map_err(|err| format!("GET admin /healthz: {err}"))?
        .status,
      200
    );
    assert_eq!(
      http_get(admin_addr, "/w/7/ops")
        .await
        .map_err(|err| format!("GET admin /w/7/ops: {err}"))?
        .status,
      404
    );

    stop.trigger();
    worker_http_handle.await??;
    let _ = rx_handle.await;
    let _ = admin_handle.await;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[cfg(feature = "role-sql")]
#[test]
fn worker_http_dispatches_through_workerd_runtime_loop() -> TestResult {
  use anydb_mock_kv::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_pg_engine::{AnyDbConfig, EngineCtx};
  use anydb_srv::worker_runtime::WorkerdRuntime;
  use anydb_tenant::TenantPlane;

  const SCRIPT: &str = "export default { async fetch(req) { const u = new URL(req.url); return new Response(req.method + ':' + u.pathname + u.search, { status: 200, headers: { 'x-from': 'workerd' } }); } };";

  fn b64_encode(raw: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
    for chunk in raw.chunks(3) {
      let triple = (u32::from(chunk[0]) << 16)
        | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
        | u32::from(*chunk.get(2).unwrap_or(&0));
      out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
      out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
      out.push(if chunk.len() > 1 {
        TABLE[((triple >> 6) & 0x3f) as usize] as char
      } else {
        '='
      });
      out.push(if chunk.len() > 2 {
        TABLE[(triple & 0x3f) as usize] as char
      } else {
        '='
      });
    }
    out
  }

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    let engine = Rc::new(EngineCtx::from_backend_with_plane(
      store,
      plane,
      &AnyDbConfig::default(),
    )?);
    let runtime = WorkerdRuntime::new(engine, obj, 64 * 1024 * 1024, 8)?;
    let b64 = b64_encode(SCRIPT.as_bytes());
    let deploy_json = format!(
      "{{\"manifest\":{{\"tenant_id\":7,\"name\":\"ops\",\"entry\":\"index.js\",\"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32c\":0,\"encoding\":\"identity\"}}],\"compat_date\":\"2026-01-01\"}},\"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
      SCRIPT.len()
    );
    let _etag = runtime.deploy_json(deploy_json.as_bytes(), 100).await?;

    let stop = Shutdown::new();
    let (fetch_tx, fetch_rx) = fetch_channel();
    let listener = bind_worker_http(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      fetch_tx,
      5_000,
      &stop,
      None,
    )?;
    let addr = listener.local_addr();
    let http_handle = listener.spawn();
    let rt_stop = stop.clone();
    let rt_handle = spawn_local(async move {
      runtime
        .run_with_wake_and_fetch(rt_stop, None, Some(fetch_rx), None)
        .await;
    });

    let hit = http_get(addr, "/w/7/ops/items?page=2")
      .await
      .map_err(|err| format!("GET /w/7/ops/items failed: {err}"))?;
    assert_eq!(hit.status, 200);
    assert!(hit.head.to_ascii_lowercase().contains("x-from: workerd"));
    assert_eq!(hit.body, "GET:/items?page=2");

    let missing = http_get(addr, "/w/7/missing")
      .await
      .map_err(|err| format!("GET /w/7/missing failed: {err}"))?;
    assert_eq!(missing.status, 404);

    stop.trigger();
    http_handle.await??;
    let _ = rt_handle.await;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
