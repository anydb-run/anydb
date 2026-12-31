//! Regression tests for SY1_32: `drain_under_grace` must poll worker and admin
//! handles concurrently so a failure behind a `stop.wait()` task triggers `stop`.

use core::{cell::Cell, error::Error, future::pending, time::Duration};
use std::{net::TcpListener, rc::Rc};

use anydb_net::Shutdown;
use anydb_runtime_meta::RuntimeMetric;
use anydb_srv::{
  admin::http::AdminState,
  config::{self, FileCfg},
  server::bootstrap::ServerBootstrap,
};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local};
use hio_exec::timeout;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn sy1_32_drain_observes_failing_sibling_behind_stop_waiting_worker() -> TestResult {
  let cfg = config::build_cfg(
    &config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--shutdown-grace-ms",
      "200",
    ])?,
    FileCfg::default(),
  )?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::new(RuntimeMetric::new()));

    let h1_stop = stop.clone();
    let h1_done = Rc::new(Cell::new(false));
    let h1_done_flag = Rc::clone(&h1_done);
    let h1 = spawn_local(async move {
      h1_stop.wait().await;
      h1_done_flag.set(true);
    });

    let h2 = spawn_local(async move {
      pending::<()>().await;
    });
    h2.cancel();

    timeout(Duration::from_secs(2), boot.drain_under_grace(vec![h1, h2]))
      .await
      .map_err(|_| "drain_under_grace must not hang waiting on h1")?;

    assert!(stop.hit(), "failing second handle must trigger stop");
    assert!(
      h1_done.get(),
      "first handle blocked on stop.wait() must wake and finish"
    );
    assert!(
      boot.take_failure().is_some(),
      "cancelled handle failure must be recorded"
    );
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sy1_32_drain_wakes_blocked_workers_when_admin_task_fails() -> TestResult {
  let occupied = TcpListener::bind("127.0.0.1:0")?;
  let occupied_addr = occupied.local_addr()?;

  let cfg = config::build_cfg(
    &config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--admin-listen",
      &occupied_addr.to_string(),
      "--shutdown-grace-ms",
      "200",
    ])?,
    FileCfg::default(),
  )?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::new(RuntimeMetric::new()));
    let admin_state = AdminState::new(
      boot.snapshot(1, 0),
      Some(Rc::clone(boot.metric())),
      Some(Rc::clone(boot.stat_li())),
      None,
    );
    boot.spawn_admin(cfg.admin_listen, admin_state);

    let h1_stop = stop.clone();
    let h1_done = Rc::new(Cell::new(false));
    let h1_done_flag = Rc::clone(&h1_done);
    let h1 = spawn_local(async move {
      h1_stop.wait().await;
      h1_done_flag.set(true);
    });

    timeout(Duration::from_secs(2), boot.drain_under_grace(vec![h1]))
      .await
      .map_err(|_| "admin bind failure must wake waiting worker and drain")?;

    assert!(stop.hit(), "admin failure must trigger stop");
    assert!(h1_done.get(), "waiting worker must finish after stop");
    assert!(
      boot.take_admin_error().is_some(),
      "admin bind error must be preserved"
    );
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
