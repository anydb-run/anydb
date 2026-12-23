//! WFQ scheduling group installation and background isolation tests (`r16h6`).

mod support;

use core::{cell::Cell, time::Duration};
use std::{error, rc::Rc};

use anydb_net::Shutdown;
use anydb_spi_tenant::Result as TenantResult;
use anydb_spi_type::DeadlineMs;
use anydb_srv::{
  config,
  server::{LeaseAuth, serve_instance, spawn_lease_renew_task},
};
use clap_args::clap::Command;
use hio::{
  Runtime,
  rt::tuning::{DEFAULT_SHARE, SchedGroup, group_share, sched_group},
  spawn_local,
};
use hio_exec::sleep;
use hio_sync::AbortToken;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Expected foreground group identifier (`SchedGroup::DEFAULT`).
const OLTP_GROUP_ID: u8 = 0;
/// Expected background group identifier (`1`, 1:4 ratio against `DEFAULT_SHARE`).
const BACKGROUND_GROUP_ID: u8 = 1;

/// Fake auth plane recording the scheduling group that drives `flush_grace`.
struct RecordingLeaseAuth {
  pending: Cell<usize>,
  seen_group: Rc<Cell<Option<u8>>>,
}

impl LeaseAuth for RecordingLeaseAuth {
  fn lease_cnt(&self) -> usize {
    0
  }

  fn pending_grace_cnt(&self) -> usize {
    self.pending.get()
  }

  async fn flush_grace(
    &self,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<usize> {
    self.seen_group.set(Some(sched_group().as_u8()));
    self.pending.set(0);
    Ok(1)
  }

  async fn stop_leases(
    &self,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<usize> {
    Ok(0)
  }
}

#[test]
fn lease_renew_task_runs_in_background_group() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let seen_group = Rc::new(Cell::new(None));
    let auth = Rc::new(RecordingLeaseAuth {
      pending: Cell::new(1),
      seen_group: Rc::clone(&seen_group),
    });
    let stop = Shutdown::new();
    spawn_lease_renew_task(auth, "pg", &stop);
    for _ in 0..50 {
      if seen_group.get().is_some() {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    stop.trigger();
    sleep(Duration::from_millis(20)).await;
    assert_eq!(seen_group.get(), Some(BACKGROUND_GROUP_ID));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn serve_instance_installs_two_level_shares_and_preserves_org_groups() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let task = spawn_local(async move {
      serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    sleep(Duration::from_millis(100)).await;
    let oltp = SchedGroup::from_raw(OLTP_GROUP_ID).ok_or("missing oltp group")?;
    let bg = SchedGroup::from_raw(BACKGROUND_GROUP_ID).ok_or("missing background group")?;
    assert_eq!(group_share(oltp), DEFAULT_SHARE);
    assert_eq!(group_share(bg), 250);
    assert_eq!(group_share(oltp), group_share(bg) * 4);
    // Per-organization WFQ slots `3..=7` stay untouched at DEFAULT_SHARE.
    for raw_id in 3_u8..=7 {
      if let Some(org_group) = SchedGroup::from_raw(raw_id) {
        assert_eq!(group_share(org_group), DEFAULT_SHARE);
      }
    }
    stop.trigger();
    let res = task.await.map_err(|_| "serve task panicked")?;
    res?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
