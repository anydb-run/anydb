//! Live admin endpoint served through the shared `hio::srv` server.
//!
//! The daemon assembly binds the admin listener of the real `serve_instance`
//! flow, and a raw HTTP/1.1 client probes every route: rendering, method
//! handling (`HEAD` answers head-only), the bounded JSON usage report and the
//! not-found fallback. Framing itself is owned by `hio::srv`; the contract
//! under test is that every endpoint and body survives the migration.

#![cfg(feature = "pg")]

mod support;

use std::{
  error,
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{
  Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
};

type TestResult = Result<(), Box<dyn error::Error>>;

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
  runtime.block_on(async {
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
    assert!(usage.starts_with("HTTP/1.1 200 OK\r\n"), "{usage}");
    assert!(usage.contains("application/json"));
    assert!(usage.contains("{\"hourly\":[],\"daily\":[]}"));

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
  })?;
  Ok(())
}
