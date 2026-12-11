//! Non-PostgreSQL module listener assembly across enabled engine modules.
//!
//! The deterministic instance supplies the PostgreSQL worker while the real
//! module listener binds the Oracle placeholder on its own port, proving that
//! every enabled protocol shares one daemon lifecycle and one admin endpoint.

#![cfg(all(feature = "pg", feature = "oracle"))]

mod support;

use std::{
  error,
  net::{AddrParseError, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_net::{ListenerCfg, NetListener, Shutdown};
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{
  Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
};

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type ReserveResult = Result<(NetListener, String), TestError>;

/// Deadline for one daemon endpoint to answer a probe.
const READY_DEADLINE: Duration = Duration::from_secs(6);
/// Pause between two probe attempts.
const PROBE_RETRY_DELAY: Duration = Duration::from_millis(20);

/// Reserves one ephemeral loopback port through the daemon's reuse-port bind.
fn reserve() -> ReserveResult {
  let listener = NetListener::bind_tcp(current_net_core(), "127.0.0.1:0", ListenerCfg::default())?;
  let addr = listener.tcp_addr()?.to_string();
  Ok((listener, addr))
}

/// Connects one async probe client to `addr`.
async fn connect(addr: &str) -> Result<TcpStream, String> {
  let sock: SocketAddr = addr
    .parse()
    .map_err(|err: AddrParseError| err.to_string())?;
  match timeout(
    Duration::from_millis(300),
    TcpStream::connect(current_net_core(), sock),
  )
  .await
  {
    Ok(Ok(stream)) => Ok(stream),
    Ok(Err(err)) => Err(err.to_string()),
    Err(_) => Err(String::from("connect timed out")),
  }
}

/// Reads one chunk, returning an empty vector on EOF.
async fn read_chunk(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
  let (res, buf) = timeout(Duration::from_millis(300), stream.read(vec![0_u8; 4096]))
    .await
    .map_err(|_| String::from("read timed out"))?;
  let n = res.map_err(|err| err.to_string())?;
  Ok(buf[..n].to_vec())
}

/// Issues one HTTP GET and returns the raw response.
async fn http_get(addr: &str, path: &str) -> String {
  let Ok(mut stream) = connect(addr).await else {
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
async fn wait_admin(addr: &str) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if http_get(addr, "/healthz").await.starts_with("HTTP/1.1 200") {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("admin endpoint {addr} did not respond"));
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

/// Waits until the Oracle placeholder accepts and drops one connection.
async fn wait_placeholder(addr: &str) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(addr).await {
      // A wake byte trips `TCP_DEFER_ACCEPT`; the placeholder then drops it,
      // so EOF or a read timeout both prove the daemon owns the port.
      let _ = stream.write_all(vec![0_u8]).await;
      let _ = stream.flush().await;
      let _ = read_chunk(&mut stream).await;
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("placeholder endpoint {addr} did not accept"));
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

#[test]
fn generic_module_listener_and_pg_share_one_lifecycle() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res, admin) = reserve()?;
    let (pg_res, pg) = reserve()?;
    let (oracle_res, oracle) = reserve()?;
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--admin-listen",
      &admin,
      "--worker-core-cnt",
      "2",
      "--pg-enabled",
      "true",
      "--pg-plain-listen",
      &pg,
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "true",
      "--oracle-plain-listen",
      &oracle,
      "--valkey-enabled",
      "false",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move {
      let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
      let opener_cluster = cluster.clone();
      server::serve_instance(
        cfg,
        instance,
        serve_stop,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        server::RealModuleListener,
      )
      .await
    });

    wait_admin(&admin).await?;
    // The admin endpoint answered, so every worker has bound its listeners;
    // release the boot reservations before probing the module ports.
    sleep(Duration::from_millis(100)).await;
    admin_res.close().await.map_err(|err| err.to_string())?;
    pg_res.close().await.map_err(|err| err.to_string())?;
    oracle_res.close().await.map_err(|err| err.to_string())?;
    wait_placeholder(&oracle).await?;

    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
