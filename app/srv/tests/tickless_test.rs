//! Idle-cluster wake pacing of the daemon assembly.
//!
//! The daemon removed its `register_wake_hook` + `infra_tick` self-excitation:
//! the infrastructure core now sleeps on exactly one lease heartbeat and every
//! other loop parks on a real event. These tests observe that contract through
//! the simulator cluster's TSO counter, which only advances when some task
//! actually talks to the cluster: a 100 Hz self-feeding tick loop would consume
//! well over a hundred TSO batches per second, while the tickless assembly
//! stays at zero for as long as no client arrives.

#![cfg(feature = "pg")]

mod support;

use std::{error, rc::Rc, time::Duration};

use anydb_kv_mock::MockCluster;
use anydb_net::Shutdown;
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Settling pause before the idle measurement window opens.
const SETTLE_DELAY: Duration = Duration::from_millis(300);
/// Idle measurement window; the removed storm ticked ~100 times inside it.
const IDLE_WINDOW: Duration = Duration::from_millis(1_200);

/// Boots the daemon over the simulator and returns its cluster and stop latch.
async fn boot_idle_daemon() -> Result<(MockClusterGuard, Shutdown), Box<dyn error::Error>> {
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
  Ok((MockClusterGuard(cluster), stop))
}

/// Keeps the simulator cluster alive for the whole measurement.
struct MockClusterGuard(MockCluster);

/// The idle cluster consumes no TSO batches while no client arrives.
///
/// Every wake of the removed self-feeding infra loop ran one `infra_tick`,
/// which renews the node lease through at least one transaction; this
/// assertion therefore fails (well over one hundred batches per window) as
/// long as the storm exists and holds (zero batches) once the app layer only
/// wakes for its heartbeat deadline. The engine-side 10 ms CDC poll window is
/// owned by the queued engine card and sits inside `infra_tick`, so it never
/// runs between two ticks.
#[test]
fn idle_cluster_consumes_no_tso_batches() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (cluster, stop) = boot_idle_daemon().await?;
    sleep(SETTLE_DELAY).await;
    let before = cluster.0.tso_batch_cnt();
    sleep(IDLE_WINDOW).await;
    let after = cluster.0.tso_batch_cnt();
    stop.trigger();
    assert_eq!(
      after, before,
      "an idle cluster must not consume TSO batches: {before} -> {after}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
