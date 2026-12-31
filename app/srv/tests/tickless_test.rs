//! Idle-cluster wake pacing of the daemon assembly.
//!
//! The infrastructure core sleeps on one lease heartbeat and every other loop
//! parks on a real event. These tests verify through `MemKvStore`'s transaction
//! clock that an idle cluster executes zero storage transactions while quiet.

mod support;

use std::{
  error,
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::AsyncReadRent;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Maximum time to wait for `/healthz` to answer `HTTP/1.1 200`.
const READY_DEADLINE: Duration = Duration::from_secs(10);
/// Pause between non-blocking `/healthz` probe attempts.
const PROBE_RETRY_DELAY: Duration = Duration::from_millis(20);
/// Settling pause after readiness before opening the idle measurement window.
const SETTLE_DELAY: Duration = Duration::from_millis(300);
/// Idle measurement window.
const IDLE_WINDOW: Duration = Duration::from_millis(1_200);

/// Reserves one released ephemeral loopback port for the daemon.
fn free_port() -> Result<SocketAddr, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

/// Boots the daemon over the simulator and returns its cluster, stop latch, and admin address.
async fn boot_idle_daemon() -> Result<(MockKvGuard, Shutdown, SocketAddr), Box<dyn error::Error>> {
  let admin_addr = free_port()?;
  let admin_arg = admin_addr.to_string();
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-plain-listen",
    "127.0.0.1:0",
    "--admin-listen",
    admin_arg.as_str(),
  ])?;
  let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
  let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
  let opener_cluster = cluster.clone();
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
  Ok((MockKvGuard(cluster), stop, admin_addr))
}

/// Probes `GET /healthz` asynchronously on the single-core runtime until it returns `HTTP/1.1 200`.
async fn wait_healthz_ready(addr: SocketAddr) -> Result<(), Box<dyn error::Error>> {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  let deadline = Instant::now() + READY_DEADLINE;
  loop {
    let attempt = async {
      let mut stream = timeout(
        Duration::from_millis(500),
        TcpStream::connect(current_net_core(), addr),
      )
      .await
      .map_err(|_| "connect timed out")?
      .map_err(|err| format!("connect failed: {err}"))?;
      let (written, _) = stream.write_all(req.as_bytes().to_vec()).await;
      written.map_err(|err| format!("write failed: {err}"))?;
      let mut body = Vec::new();
      loop {
        let (res, chunk) = timeout(Duration::from_millis(500), stream.read(vec![0_u8; 4096]))
          .await
          .map_err(|_| "read timed out")?;
        let cnt = res.map_err(|err| format!("read failed: {err}"))?;
        if cnt == 0 {
          break;
        }
        body.extend_from_slice(&chunk.as_slice()[..cnt]);
      }
      Ok::<String, String>(String::from_utf8_lossy(&body).into_owned())
    }
    .await;
    if let Ok(resp) = attempt
      && resp.starts_with("HTTP/1.1 200")
    {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("admin /healthz on {addr} did not return 200 before deadline").into());
    }
    sleep(PROBE_RETRY_DELAY).await;
  }
}

/// Keeps the simulator cluster alive for the whole measurement.
struct MockKvGuard(MockKvCluster);

#[test]
fn idle_cluster_consumes_no_tso_batches() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let (cluster, stop, admin_addr) = boot_idle_daemon().await?;
    wait_healthz_ready(admin_addr).await?;
    sleep(SETTLE_DELAY).await;
    let store = cluster.0.store();
    let before_txn = store.begin(None).await?;
    let before = before_txn.start_ts();
    before_txn.rollback().await?;
    sleep(IDLE_WINDOW).await;
    let after_txn = store.begin(None).await?;
    let after = after_txn.start_ts();
    after_txn.rollback().await?;
    stop.trigger();
    assert_eq!(
      after,
      HlcTs::new(before.physical_ms, before.logical.saturating_add(1)),
      "an idle cluster must not advance the storage transaction clock: {before:?} -> {after:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
