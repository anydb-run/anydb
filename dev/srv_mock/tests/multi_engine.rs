//! Standalone smoke test of the deterministic daemon topology.
//!
//! The test binds ephemeral ports and drives the same [`run_until`] entry point
//! the binary serves, proving that the admin endpoint and every enabled protocol
//! engine accept connections on one shared event loop and stop cleanly.

use std::{
  error,
  net::{SocketAddr, TcpListener},
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_srv::config;
use clap_args::clap::Command;
use hio::{
  Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
};

/// Readiness deadline of one daemon endpoint.
const READY_DEADLINE: Duration = Duration::from_secs(15);
/// Pause between two readiness probes.
const RETRY_DELAY: Duration = Duration::from_millis(50);
/// Per-operation socket timeout.
const IO_TIMEOUT: Duration = Duration::from_millis(500);

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

/// Reserves one ephemeral loopback port and releases it for the daemon.
fn free_port() -> Result<u16, TestError> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.port())
}

/// Connects one async probe client to `port`.
async fn connect(port: u16) -> Result<TcpStream, String> {
  let sock = SocketAddr::from(([127, 0, 0, 1], port));
  match timeout(IO_TIMEOUT, TcpStream::connect(current_net_core(), sock)).await {
    Ok(Ok(stream)) => Ok(stream),
    Ok(Err(err)) => Err(err.to_string()),
    Err(_) => Err(String::from("connect timed out")),
  }
}

/// Reads one chunk, returning an empty vector on EOF.
async fn read_chunk(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
  let (res, buf) = timeout(IO_TIMEOUT, stream.read(vec![0_u8; 4096]))
    .await
    .map_err(|_| String::from("read timed out"))?;
  let n = res.map_err(|err| err.to_string())?;
  Ok(buf[..n].to_vec())
}

/// Issues one HTTP GET and returns the raw response.
async fn http_get(port: u16, path: &str) -> String {
  let Ok(mut stream) = connect(port).await else {
    return String::new();
  };
  let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  let (res, _) = stream.write_all(request.into_bytes()).await;
  if res.is_err() || stream.flush().await.is_err() {
    return String::new();
  }
  let mut body = Vec::new();
  loop {
    let Ok(chunk) = read_chunk(&mut stream).await else {
      break;
    };
    if chunk.is_empty() {
      break;
    }
    body.extend_from_slice(&chunk);
  }
  String::from_utf8_lossy(&body).into_owned()
}

/// Waits until the admin endpoint answers a health probe.
async fn wait_admin(port: u16) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if http_get(port, "/healthz").await.starts_with("HTTP/1.1 200") {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("admin endpoint {port} did not respond"));
    }
    sleep(RETRY_DELAY).await;
  }
}

/// Verifies that the PostgreSQL listener answers an SSLRequest negotiation.
async fn probe_pg(port: u16) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(port).await {
      // SSLRequest: length 8, code 80877103.
      let (res, _) = stream.write_all(vec![0, 0, 0, 8, 4, 210, 22, 47]).await;
      if res.is_ok()
        && let Ok(chunk) = read_chunk(&mut stream).await
        && matches!(chunk.first(), Some(b'N' | b'S'))
      {
        return Ok(());
      }
    }
    if Instant::now() >= deadline {
      return Err(String::from("postgresql listener did not answer"));
    }
    sleep(RETRY_DELAY).await;
  }
}

/// Verifies that the Valkey listener answers a RESP `PING`.
async fn probe_valkey(port: u16) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(port).await {
      let (res, _) = stream.write_all(b"*1\r\n$4\r\nPING\r\n".to_vec()).await;
      if res.is_ok()
        && let Ok(chunk) = read_chunk(&mut stream).await
        && String::from_utf8_lossy(&chunk).contains("PONG")
      {
        return Ok(());
      }
    }
    if Instant::now() >= deadline {
      return Err(String::from("valkey listener did not answer"));
    }
    sleep(RETRY_DELAY).await;
  }
}

/// Verifies that the MariaDB listener sends its server-first greeting.
async fn probe_mariadb(port: u16) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(port).await
      && let Ok(chunk) = read_chunk(&mut stream).await
      && !chunk.is_empty()
    {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(String::from("mariadb listener did not greet"));
    }
    sleep(RETRY_DELAY).await;
  }
}

/// Verifies that the Oracle placeholder accepts one connection.
///
/// The placeholder drops every accepted transport immediately, so the write
/// may race the FIN; a completed connect already proves the listener is bound.
async fn probe_placeholder(port: u16) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if connect(port).await.is_ok() {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(String::from("oracle placeholder did not accept"));
    }
    sleep(RETRY_DELAY).await;
  }
}

/// Parses one listener address without leaking an absolute path.
fn addr(port: u16) -> String {
  format!("127.0.0.1:{port}")
}

#[test]
fn every_enabled_engine_serves_one_shared_lifecycle() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let admin = free_port()?;
    let pg = free_port()?;
    let mariadb = free_port()?;
    let oracle = free_port()?;
    let valkey = free_port()?;
    let matches = config::configure_cmd(Command::new("anydbd-mock")).try_get_matches_from([
      "anydbd-mock",
      "--admin-listen",
      &addr(admin),
      "--worker-core-cnt",
      "1",
      "--pg-enabled",
      "true",
      "--pg-plain-listen",
      &addr(pg),
      "--mariadb-enabled",
      "true",
      "--mariadb-plain-listen",
      &addr(mariadb),
      "--oracle-enabled",
      "true",
      "--oracle-plain-listen",
      &addr(oracle),
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      &addr(valkey),
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move { anydb_srv_mock::run_until(cfg, serve_stop).await });

    wait_admin(admin).await?;
    probe_pg(pg).await?;
    probe_mariadb(mariadb).await?;
    probe_valkey(valkey).await?;
    probe_placeholder(oracle).await?;
    let metrics = http_get(admin, "/metrics").await;
    assert!(
      metrics.contains("anydb_core_cnt{role=\"worker\"} 1"),
      "admin metrics must report the shared worker: {metrics}"
    );

    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
