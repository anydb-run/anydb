//! Idle-cluster wake pacing of the daemon assembly.
//!
//! The infrastructure core sleeps on one lease heartbeat and every other loop
//! parks on a real event. These tests verify through `MemKvStore`'s transaction
//! clock that an idle cluster executes zero storage transactions while quiet.

mod support;

use std::{error, rc::Rc, time::Duration};

use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local};
use hio_exec::sleep;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Settling pause before the idle measurement window opens.
const SETTLE_DELAY: Duration = Duration::from_millis(300);
/// Idle measurement window.
const IDLE_WINDOW: Duration = Duration::from_millis(1_200);

/// Boots the daemon over the simulator and returns its cluster and stop latch.
async fn boot_idle_daemon() -> Result<(MockKvGuard, Shutdown), Box<dyn error::Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--pg-plain-listen",
    "127.0.0.1:0",
    "--admin-listen",
    "127.0.0.1:0",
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
  Ok((MockKvGuard(cluster), stop))
}

/// Keeps the simulator cluster alive for the whole measurement.
struct MockKvGuard(MockKvCluster);

#[test]
fn idle_cluster_consumes_no_tso_batches() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (cluster, stop) = boot_idle_daemon().await?;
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
  })?;
  Ok(())
}
