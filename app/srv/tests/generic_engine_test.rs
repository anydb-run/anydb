//! Non-PostgreSQL engine listener assembly across the enabled protocol modules.

#![cfg(any(feature = "mariadb", feature = "oracle", feature = "valkey"))]

#[cfg(feature = "valkey")]
use core::future::Future;
#[cfg(feature = "valkey")]
use std::net::TcpListener;
use std::{
  error,
  net::{AddrParseError, SocketAddr},
  time::{Duration, Instant},
};

use anydb::module_li;
use anydb_base::EngineKind;
#[cfg(feature = "valkey")]
use anydb_net::Shutdown;
use anydb_net::{ListenerCfg, NetListener};
use anydb_srv::{config, server};
use clap_args::clap::Command;
#[cfg(feature = "valkey")]
use hio::spawn_local;
use hio::{
  Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  chan::mpmc,
  net::current_net_core,
  tcp::TcpStream,
  time::{sleep, timeout},
};

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

/// Deadline for one daemon endpoint to answer a probe.
const READY_DEADLINE: Duration = Duration::from_secs(6);
/// Deadline that bounds one topology join.
#[cfg(feature = "valkey")]
const JOIN_DEADLINE: Duration = Duration::from_secs(12);
/// Grace period used by the drain timeout test.
#[cfg(feature = "valkey")]
const DRAIN_GRACE_MS: u64 = 100;
/// Pause between two probe attempts.
const PROBE_RETRY_DELAY: Duration = Duration::from_millis(20);
/// Per-operation probe timeout.
const PROBE_TIMEOUT: Duration = Duration::from_millis(300);
/// Byte that trips `TCP_DEFER_ACCEPT` for a server that speaks first.
const WAKE_BYTE: u8 = 0;

/// Reserves one ephemeral loopback port through the daemon's reuse-port bind.
fn reserve() -> Result<(NetListener, String), TestError> {
  let listener = NetListener::bind_tcp(current_net_core(), "127.0.0.1:0", ListenerCfg::default())?;
  let addr = listener.tcp_addr()?.to_string();
  Ok((listener, addr))
}

/// Builds a daemon configuration with the given listener overrides.
fn build_cfg<S: AsRef<str>>(
  admin: &str,
  worker_cnt: usize,
  extra: &[(S, S)],
) -> Result<config::DaemonCfg, TestError> {
  let mut arg_li = vec![
    String::from("anydbd"),
    String::from("--admin-listen"),
    admin.to_owned(),
    String::from("--worker-core-cnt"),
    worker_cnt.to_string(),
  ];
  for (name, value) in extra {
    arg_li.push(name.as_ref().to_owned());
    arg_li.push(value.as_ref().to_owned());
  }
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(arg_li)?;
  Ok(config::build_cfg(&matches, config::FileCfg::default())?)
}

/// Valkey-only listener overrides.
#[cfg(feature = "valkey")]
fn valkey_extra(addr: &str) -> Vec<(&str, &str)> {
  vec![
    ("--pg-enabled", "false"),
    ("--mariadb-enabled", "false"),
    ("--oracle-enabled", "false"),
    ("--valkey-enabled", "true"),
    ("--valkey-plain-listen", addr),
  ]
}

/// Connects one async probe client to `addr`.
async fn connect(addr: &str) -> Result<TcpStream, String> {
  let sock: SocketAddr = addr
    .parse()
    .map_err(|err: AddrParseError| err.to_string())?;
  match timeout(PROBE_TIMEOUT, TcpStream::connect(current_net_core(), sock)).await {
    Ok(Ok(stream)) => Ok(stream),
    Ok(Err(err)) => Err(err.to_string()),
    Err(_) => Err(String::from("connect timed out")),
  }
}

/// Writes one raw request and flushes it.
async fn write_raw(stream: &mut TcpStream, raw: Vec<u8>) -> Result<(), String> {
  let (res, _) = stream.write_all(raw).await;
  res.map_err(|err| err.to_string())?;
  stream.flush().await.map_err(|err| err.to_string())
}

/// Reads one chunk, returning an empty vector on EOF.
async fn read_chunk(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
  let (res, buf) = timeout(PROBE_TIMEOUT, stream.read(vec![0_u8; 4096]))
    .await
    .map_err(|_| String::from("read timed out"))?;
  let n = res.map_err(|err| err.to_string())?;
  Ok(buf[..n].to_vec())
}

/// Issues one HTTP GET and returns the raw response.
async fn http_get(addr: &str, path: &str) -> Result<String, String> {
  let mut stream = connect(addr).await?;
  let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  write_raw(&mut stream, request.into_bytes()).await?;
  let mut body = Vec::new();
  loop {
    let chunk = read_chunk(&mut stream).await?;
    if chunk.is_empty() {
      break;
    }
    body.extend_from_slice(&chunk);
    if body.len() > 1 << 20 {
      break;
    }
  }
  Ok(String::from_utf8_lossy(&body).into_owned())
}

/// Waits until the admin endpoint answers a health probe.
async fn wait_admin(addr: &str) -> Result<String, String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(resp) = http_get(addr, "/healthz").await
      && resp.starts_with("HTTP/1.1 200")
    {
      return Ok(resp);
    }
    if Instant::now() >= deadline {
      return Err(format!("admin endpoint {addr} did not respond"));
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

/// Waits until the Valkey listener answers a RESP command.
async fn wait_valkey(addr: &str) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(addr).await
      && write_raw(&mut stream, b"PING\r\n".to_vec()).await.is_ok()
      && let Ok(chunk) = read_chunk(&mut stream).await
      && chunk
        .first()
        .is_some_and(|byte| matches!(byte, b'+' | b'-'))
    {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("valkey endpoint {addr} did not answer"));
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

/// Waits until a server-first protocol sends its greeting.
///
/// The listener sets `TCP_DEFER_ACCEPT`, so a read-only probe is not accepted
/// until the defer timer expires; one wake byte makes the accept immediate.
async fn wait_server_bytes(addr: &str) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(addr).await
      && write_raw(&mut stream, vec![WAKE_BYTE]).await.is_ok()
      && let Ok(chunk) = read_chunk(&mut stream).await
      && !chunk.is_empty()
    {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("protocol endpoint {addr} did not answer"));
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

/// Waits until the placeholder listener accepts and closes one connection.
async fn wait_accepted_and_closed(addr: &str) -> Result<(), String> {
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    if let Ok(mut stream) = connect(addr).await {
      // The wake byte trips `TCP_DEFER_ACCEPT`; the placeholder then drops the
      // transport, so EOF or a reset proves the daemon owns the port while a
      // probe swallowed by the boot reservation only times out.
      let _ = write_raw(&mut stream, vec![WAKE_BYTE]).await;
      match read_chunk(&mut stream).await {
        Ok(_) => return Ok(()),
        Err(err) if err != "read timed out" => return Ok(()),
        Err(_) => {}
      }
    }
    if Instant::now() >= deadline {
      return Err(format!("placeholder endpoint {addr} did not accept"));
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

/// Plain listener flag of one engine module.
const fn listen_flag(kind: EngineKind) -> &'static str {
  match kind {
    EngineKind::Pg => "--pg-plain-listen",
    EngineKind::MariaDb => "--mariadb-plain-listen",
    EngineKind::Oracle => "--oracle-plain-listen",
    EngineKind::Valkey => "--valkey-plain-listen",
  }
}

/// Waits until one enabled engine module answers on its listener.
async fn wait_module(kind: EngineKind, addr: &str) -> Result<(), String> {
  let result = match kind {
    EngineKind::Valkey => wait_valkey(addr).await,
    EngineKind::MariaDb => wait_server_bytes(addr).await,
    EngineKind::Oracle => wait_accepted_and_closed(addr).await,
    EngineKind::Pg => Ok(()),
  };
  result.map_err(|err| format!("{kind:?}: {err}"))
}

/// Serves `cfg` and drives `probe` on the same event loop, then stops.
#[cfg(feature = "valkey")]
async fn serve_probed<F>(cfg: config::DaemonCfg, probe: F) -> TestResult
where
  F: Future<Output = Result<(), String>> + 'static,
{
  let stop = Shutdown::new();
  let trigger = stop.clone();
  let probe = spawn_local(async move {
    let result = probe.await;
    trigger.trigger();
    result
  });
  let serve_result = server::serve(cfg, stop).await;
  let probe_result = probe.await?;
  serve_result?;
  probe_result?;
  Ok(())
}

/// Closes one boot reservation and waits for the driver to release it.
async fn close_reservation(listener: NetListener) -> Result<(), String> {
  listener.close().await.map_err(|err| err.to_string())
}

#[cfg(any(feature = "mariadb", feature = "oracle", feature = "valkey"))]
#[test]
fn enabled_engine_li_listen_on_protocol_ports_and_stop() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res, admin) = reserve()?;
    let mut extra: Vec<(String, String)> =
      vec![(String::from("--pg-enabled"), String::from("false"))];
    let mut target_li = Vec::new();
    let mut reservation_li = Vec::new();
    for desc in module_li() {
      if desc.kind == EngineKind::Pg {
        continue;
      }
      let (reservation, addr) = reserve()?;
      extra.push((String::from(listen_flag(desc.kind)), addr.clone()));
      target_li.push((desc.kind, addr));
      reservation_li.push(reservation);
    }
    let cfg = build_cfg(&admin, 2, &extra)?;
    let (stop_close, stop_rx) = mpmc::null_async();
    let topo = runtime.spawn_blocking(move || server::run_topology_until(cfg, stop_rx));

    wait_admin(&admin).await?;
    // Every core has bound its listeners once the admin endpoint answers and
    // the event loop has settled; release the boot reservations before probing.
    sleep(Duration::from_millis(100)).await;
    close_reservation(admin_res).await?;
    for reservation in reservation_li {
      close_reservation(reservation).await?;
    }
    for (kind, addr) in &target_li {
      wait_module(*kind, addr).await?;
    }

    drop(stop_close);
    let joined = topo.await;
    joined??;
    Ok(())
  })
}

#[cfg(feature = "valkey")]
#[test]
fn generic_serve_multicore_reinitializes_scope_across_two_runs() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res1, admin1) = reserve()?;
    let (valkey_res1, valkey1) = reserve()?;
    let (admin_res2, admin2) = reserve()?;
    let (valkey_res2, valkey2) = reserve()?;
    let cfg1 = build_cfg(&admin1, 2, &valkey_extra(&valkey1))?;
    let cfg2 = build_cfg(&admin2, 2, &valkey_extra(&valkey2))?;

    let probe1 = async move {
      wait_admin(&admin1).await?;
      sleep(Duration::from_millis(50)).await;
      close_reservation(admin_res1).await?;
      close_reservation(valkey_res1).await?;
      wait_valkey(&valkey1).await?;
      let metrics = http_get(&admin1, "/metrics").await?;
      if !metrics.contains("anydb_core_cnt{role=\"worker\"} 2") {
        return Err(format!("first run metrics: {metrics}"));
      }
      Ok(())
    };
    serve_probed(cfg1, probe1).await?;

    // The second run reuses the thread and must rebuild the module scope,
    // including a fresh Valkey runtime and lease renewal task.
    let probe2 = async move {
      wait_admin(&admin2).await?;
      sleep(Duration::from_millis(50)).await;
      close_reservation(admin_res2).await?;
      close_reservation(valkey_res2).await?;
      wait_valkey(&valkey2).await?;
      let metrics = http_get(&admin2, "/metrics").await?;
      if !metrics.contains("anydb_core_cnt{role=\"worker\"} 2") {
        return Err(format!("second run metrics: {metrics}"));
      }
      Ok(())
    };
    serve_probed(cfg2, probe2).await?;
    Ok(())
  })
}

#[cfg(feature = "valkey")]
#[test]
fn generic_topology_multicore_stops_on_stop_rx() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res, admin) = reserve()?;
    let (valkey_res, valkey) = reserve()?;
    let cfg = build_cfg(&admin, 2, &valkey_extra(&valkey))?;
    let (stop_close, stop_rx) = mpmc::null_async();
    let topo = runtime.spawn_blocking(move || server::run_topology_until(cfg, stop_rx));

    wait_admin(&admin).await?;
    sleep(Duration::from_millis(100)).await;
    close_reservation(admin_res).await?;
    close_reservation(valkey_res).await?;
    wait_valkey(&valkey).await?;
    let metrics = http_get(&admin, "/metrics").await?;
    assert!(
      metrics.contains("anydb_core_cnt{role=\"worker\"} 2"),
      "the pinned topology must report both worker cores: {metrics}"
    );

    drop(stop_close);
    let joined = topo.await;
    joined??;
    Ok(())
  })
}

#[cfg(feature = "valkey")]
#[test]
fn topology_admin_bind_failure_wakes_siblings() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    // A plain listener does not share its port, so the daemon's reuse-port
    // admin bind fails even though only one core owns the admin endpoint.
    let occupied = TcpListener::bind("127.0.0.1:0")?;
    let admin = occupied.local_addr()?.to_string();
    let (_valkey_res, valkey) = reserve()?;
    let cfg = build_cfg(&admin, 2, &valkey_extra(&valkey))?;
    let (_stop_close, stop_rx) = mpmc::null_async();
    let topo = runtime.spawn_blocking(move || server::run_topology_until(cfg, stop_rx));
    let joined = timeout(JOIN_DEADLINE, topo).await;
    let joined = joined.map_err(|_| String::from("topology hung after the admin bind failure"))?;
    let result = joined?;
    assert!(
      result.is_err(),
      "an admin bind failure must fail the whole topology"
    );
    Ok(())
  })
}

#[cfg(all(feature = "pg", feature = "valkey", feature = "mariadb"))]
#[test]
fn pg_valkey_mariadb_coexist_and_stop() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res, admin) = reserve()?;
    let (pg_res, pg) = reserve()?;
    let (valkey_res, valkey) = reserve()?;
    let (maria_res, maria) = reserve()?;
    let cfg = build_cfg(
      &admin,
      2,
      &[
        ("--pg-enabled", "true"),
        ("--pg-plain-listen", pg.as_str()),
        ("--mariadb-enabled", "true"),
        ("--mariadb-plain-listen", maria.as_str()),
        ("--oracle-enabled", "false"),
        ("--valkey-enabled", "true"),
        ("--valkey-plain-listen", valkey.as_str()),
        ("--shutdown-grace-ms", "1000"),
      ],
    )?;
    let probe = async move {
      wait_admin(&admin).await?;
      sleep(Duration::from_millis(50)).await;
      close_reservation(admin_res).await?;
      let metrics = http_get(&admin, "/metrics").await?;
      if !metrics.contains("anydb_core_cnt{role=\"worker\"} 2") {
        return Err(format!("multi-engine metrics: {metrics}"));
      }
      Ok(())
    };
    serve_probed(cfg, probe).await?;
    drop(pg_res);
    drop(valkey_res);
    drop(maria_res);
    Ok(())
  })
}

#[cfg(feature = "valkey")]
#[test]
fn valkey_invalid_pd_fails_startup() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-enabled",
      "false",
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "false",
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--worker-core-cnt",
      "1",
      "--pd-endpoint-li",
      "127.0.0.1:1",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let result = timeout(JOIN_DEADLINE, server::serve(cfg, Shutdown::new())).await;
    let result = result.map_err(|_| String::from("valkey startup with an unreachable PD hung"))?;
    assert!(
      result.is_err(),
      "valkey must propagate the PD connection failure"
    );
    Ok(())
  })
}

#[cfg(feature = "valkey")]
#[test]
fn valkey_lease_renewal_survives_and_stops() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res, admin) = reserve()?;
    let (valkey_res, valkey) = reserve()?;
    let cfg = build_cfg(&admin, 2, &valkey_extra(&valkey))?;
    let renew_ms = anydb_tenant::LEASE_RENEW_MARGIN_MS / 2 + 200;
    let probe = async move {
      wait_admin(&admin).await?;
      sleep(Duration::from_millis(50)).await;
      close_reservation(admin_res).await?;
      close_reservation(valkey_res).await?;
      wait_valkey(&valkey).await?;
      // Cross one full renewal interval: the renewal task must keep the core
      // healthy and then abort on the shutdown latch.
      sleep(Duration::from_millis(renew_ms)).await;
      let health = http_get(&admin, "/healthz").await?;
      if !health.starts_with("HTTP/1.1 200") {
        return Err(format!("health after renewal: {health}"));
      }
      wait_valkey(&valkey).await
    };
    serve_probed(cfg, probe).await
  })
}

#[cfg(feature = "valkey")]
#[test]
fn drain_under_grace_bounds_a_stuck_admin_request() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (admin_res, admin) = reserve()?;
    let (_valkey_res, valkey) = reserve()?;
    let grace = DRAIN_GRACE_MS.to_string();
    let cfg = build_cfg(
      &admin,
      1,
      &[
        ("--pg-enabled", "false"),
        ("--mariadb-enabled", "false"),
        ("--oracle-enabled", "false"),
        ("--valkey-enabled", "true"),
        ("--valkey-plain-listen", valkey.as_str()),
        ("--shutdown-grace-ms", grace.as_str()),
      ],
    )?;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let holder = spawn_local(async move {
      wait_admin(&admin).await?;
      sleep(Duration::from_millis(50)).await;
      close_reservation(admin_res).await?;
      let mut held = connect(&admin).await?;
      // Hold a partial request head open; the admin drain cannot finish
      // until its read deadline, so only the grace timeout releases serve.
      write_raw(
        &mut held,
        b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n".to_vec(),
      )
      .await?;
      sleep(Duration::from_millis(100)).await;
      trigger.trigger();
      sleep(Duration::from_millis(3_000)).await;
      drop(held);
      Ok::<(), String>(())
    });
    let start = Instant::now();
    let serve_result = server::serve(cfg, stop).await;
    let elapsed = start.elapsed();
    let holder_result = holder.await?;
    serve_result?;
    holder_result?;
    assert!(
      elapsed < Duration::from_secs(6),
      "drain exceeded its bound: {elapsed:?}"
    );
    Ok(())
  })
}
