//! Daemon-run isolation of the deterministic Valkey plane.
//!
//! Two `run_until` invocations in one process must never share keyspace data,
//! sessions or auth state. The test writes one key in the first run and proves
//! the second run starts from an empty plane while still serving commands.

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
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
};

/// Readiness deadline of one daemon run.
const READY_DEADLINE: Duration = Duration::from_secs(15);
/// Pause between two readiness probes.
const RETRY_DELAY: Duration = Duration::from_millis(50);
/// Per-operation socket timeout.
const IO_TIMEOUT: Duration = Duration::from_millis(500);
/// Key written by the first run and probed by the second.
const PROBE_KEY: &str = "isolation:probe";
/// Value written by the first run.
const PROBE_VALUE: &str = "first-run";

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

/// Reserves one ephemeral loopback port and releases it for the daemon.
fn free_port() -> Result<u16, TestError> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.port())
}

/// Builds one valkey-only daemon configuration on fresh ports.
fn valkey_cfg(admin: u16, valkey: u16) -> Result<config::DaemonCfg, TestError> {
  let addr = |port: u16| format!("127.0.0.1:{port}");
  let matches = config::configure_cmd(Command::new("anydbd-mock")).try_get_matches_from([
    "anydbd-mock",
    "--admin-listen",
    &addr(admin),
    "--worker-core-cnt",
    "1",
    "--pg-enabled",
    "false",
    "--mariadb-enabled",
    "false",
    "--oracle-enabled",
    "false",
    "--valkey-enabled",
    "true",
    "--valkey-plain-listen",
    &addr(valkey),
  ])?;
  Ok(config::build_cfg(&matches, config::FileCfg::default())?)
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

/// Sends one RESP command and returns its first complete reply line.
async fn command(port: u16, arg_li: &[&str]) -> Result<String, String> {
  let mut stream = connect(port).await?;
  let mut request = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    request.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
  }
  let (res, _) = stream.write_all(request).await;
  res.map_err(|err| err.to_string())?;
  stream.flush().await.map_err(|err| err.to_string())?;
  let mut reply = Vec::new();
  loop {
    let chunk = read_chunk(&mut stream).await?;
    if chunk.is_empty() {
      break;
    }
    reply.extend_from_slice(&chunk);
    if reply.windows(2).any(|pair| pair == b"\r\n") {
      break;
    }
  }
  String::from_utf8(reply).map_err(|err| err.to_string())
}

/// Waits until the Valkey listener answers a RESP `PING`.
async fn wait_valkey(port: u16) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(reply) = command(port, &["PING"]).await
      && reply.starts_with("+PONG")
    {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("valkey endpoint {port} did not respond"));
    }
    sleep(RETRY_DELAY).await;
  }
}

/// A second daemon run must not observe the first run's stored key.
#[test]
fn restart_starts_from_an_empty_simulator() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let admin = free_port()?;
    let valkey = free_port()?;
    let cfg = valkey_cfg(admin, valkey)?;
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move { anydb_srv_mock::run_until(cfg, serve_stop).await });
    wait_valkey(valkey).await?;
    let reply = command(valkey, &["SET", PROBE_KEY, PROBE_VALUE]).await?;
    assert_eq!(reply, "+OK\r\n", "first run must store the probe key");
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;

    let admin = free_port()?;
    let valkey = free_port()?;
    let cfg = valkey_cfg(admin, valkey)?;
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move { anydb_srv_mock::run_until(cfg, serve_stop).await });
    wait_valkey(valkey).await?;
    let reply = command(valkey, &["GET", PROBE_KEY]).await?;
    assert_eq!(
      reply, "$-1\r\n",
      "second run must not observe the first run's key"
    );
    let reply = command(valkey, &["SET", PROBE_KEY, "second-run"]).await?;
    assert_eq!(reply, "+OK\r\n", "second run must serve writes");
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
