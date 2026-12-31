use core::{
  cell::{Cell, RefCell},
  future::pending,
  time::Duration,
};
use std::{
  error,
  ffi::OsString,
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  rc::Rc,
  thread::{Builder as ThreadBuilder, sleep as thread_sleep},
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, FileCfg},
  error::Error,
  reload::{
    ReloadCfg, ReloadController, ReloadOutcome, UnpinnedReexecGuard, drain_bus,
    spawn_core_drain_agent,
  },
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, RawDevCache, validate_node_roles},
  server::bootstrap::{await_listener_li, spawn_stop_bridge, stop_bus},
};
use clap_args::clap::Command;
use hio::{
  MockRuntime, Runtime,
  conn::{
    CoreCfg, CoreHook, CoreServer, DehydratedOverlay, HandshakeOutcome, ListenerCfg,
    ProtocolServer, RawConn, ResumedConn, RunOutcome, bind_tcp, connect_tcp,
  },
  rt::{PlatDriver, PlatTopo, run_each_resolved, run_each_unpinned_with},
  spawn_local,
  time::now_ns,
  topo::{Placement, Topology},
};
use hio_chan::{
  MAsyncRx, MAsyncTx,
  mpmc::{self},
};
use hio_conn::{CoreStat as ServerStat, IdleSession};
use hio_exec::{sleep, timeout};
use hio_sync::AbortToken;
use sd_reload::{DrainGate, GracefulReload, Signal};

use crate::common::{MockReload, TestResult, unique_dir};

#[test]
fn single_stop_bridge_wakes_both_backend_and_protocol_across_two_cores_on_one_signal() -> TestResult
{
  // Mode 1: Single per-core stop signal arrives via StopTx while external null_tx stays alive.
  let (stop_tx_li, stop_rx_raw) = stop_bus(2);
  let rx0 = stop_rx_raw[0].clone();
  let rx1 = stop_rx_raw[1].clone();
  let (ext_tx, ext_rx) = mpmc::null_async();

  let started = Instant::now();
  let outcome_li = run_each_unpinned_with(
    2,
    |_core_idx, _cpu, builder| builder,
    move |ctx| {
      let core_rx = if ctx.core_idx == 0 {
        Some(rx0.clone())
      } else {
        Some(rx1.clone())
      };
      let ext = ext_rx.clone();
      let tx_li = stop_tx_li.clone();
      async move {
        let stop = Shutdown::new();
        spawn_stop_bridge(stop.clone(), core_rx, ext);

        let backend_stop = stop.clone();
        let backend_task = spawn_local(async move {
          backend_stop.wait().await;
          1_u8
        });

        let proto_stop = stop.clone();
        let proto_task = spawn_local(async move {
          proto_stop.wait().await;
          1_u8
        });

        if ctx.core_idx == 0 {
          sleep(Duration::from_millis(25)).await;
          for tx in &tx_li {
            let _ = tx.try_send(());
          }
        }

        let b_res = timeout(Duration::from_secs(2), backend_task)
          .await
          .map_err(|_| String::from("backend task timed out waiting on stop"))?
          .map_err(|err| err.to_string())?;
        let p_res = timeout(Duration::from_secs(2), proto_task)
          .await
          .map_err(|_| String::from("protocol task timed out waiting on stop"))?
          .map_err(|err| err.to_string())?;
        Ok::<u8, String>(b_res + p_res)
      }
    },
  )?;
  drop(ext_tx);
  assert!(started.elapsed() < Duration::from_secs(2));
  assert_eq!(outcome_li.len(), 2);
  for res in outcome_li {
    assert_eq!(res?, 2);
  }

  // Mode 2: Dropping external Null sender once wakes backend + protocol on both cores.
  let (_unused_tx_li, stop_rx_raw2) = stop_bus(2);
  let rx2_0 = stop_rx_raw2[0].clone();
  let rx2_1 = stop_rx_raw2[1].clone();
  let (ext_tx2, ext_rx2) = mpmc::null_async();
  let stopper = ThreadBuilder::new()
    .name(String::from("if125_ext_stop"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      thread_sleep(Duration::from_millis(30));
      drop(ext_tx2);
    })?;
  let outcome_li2 = run_each_unpinned_with(
    2,
    |_core_idx, _cpu, builder| builder,
    move |ctx| {
      let core_rx = if ctx.core_idx == 0 {
        Some(rx2_0.clone())
      } else {
        Some(rx2_1.clone())
      };
      let ext = ext_rx2.clone();
      async move {
        let stop = Shutdown::new();
        spawn_stop_bridge(stop.clone(), core_rx, ext);
        let b_stop = stop.clone();
        let b_task = spawn_local(async move {
          b_stop.wait().await;
          1_u8
        });
        let p_stop = stop.clone();
        let p_task = spawn_local(async move {
          p_stop.wait().await;
          1_u8
        });
        let b = timeout(Duration::from_secs(2), b_task)
          .await
          .map_err(|_| String::from("external close backend timeout"))?
          .map_err(|err| err.to_string())?;
        let p = timeout(Duration::from_secs(2), p_task)
          .await
          .map_err(|_| String::from("external close proto timeout"))?
          .map_err(|err| err.to_string())?;
        Ok::<u8, String>(b + p)
      }
    },
  )?;
  stopper.join().map_err(|_| "stopper thread panicked")?;
  for res in outcome_li2 {
    assert_eq!(res?, 2);
  }
  Ok(())
}

#[test]
fn await_listener_li_propagates_first_or_last_failure_without_stalling() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    // Subcase A: first listener stalled on stop.wait(), last listener fails immediately.
    let stop_a = Shutdown::new();
    let s1 = stop_a.clone();
    let h1 = spawn_local(async move {
      s1.wait().await;
      Ok(())
    });
    let h2 = spawn_local(async move {
      sleep(Duration::from_millis(15)).await;
      Err(Error::Server(String::from(
        "last listener bind/serve error",
      )))
    });
    let res_a = timeout(
      Duration::from_secs(2),
      await_listener_li(&stop_a, vec![h1, h2]),
    )
    .await;
    let inner_a = res_a.map_err(|_| "await_listener_li stalled behind first listener")?;
    assert!(
      matches!(inner_a, Err(Error::Server(ref msg)) if msg == "last listener bind/serve error"),
      "expected exact last-listener Error::Server diagnostic, got: {inner_a:?}"
    );
    assert!(
      stop_a.hit(),
      "last listener failure must trigger core shutdown"
    );

    // Subcase B (reverse): first listener fails, last listener stalled on stop.wait().
    let stop_b = Shutdown::new();
    let f1 = spawn_local(async move {
      sleep(Duration::from_millis(15)).await;
      Err(Error::Server(String::from("first listener error")))
    });
    let s2 = stop_b.clone();
    let f2 = spawn_local(async move {
      s2.wait().await;
      Ok(())
    });
    let res_b = timeout(
      Duration::from_secs(2),
      await_listener_li(&stop_b, vec![f1, f2]),
    )
    .await;
    let inner_b = res_b.map_err(|_| "await_listener_li stalled behind last listener")?;
    assert!(
      matches!(inner_b, Err(Error::Server(ref msg)) if msg == "first listener error"),
      "expected exact first-listener Error::Server diagnostic, got: {inner_b:?}"
    );
    assert!(
      stop_b.hit(),
      "first listener failure must trigger core shutdown"
    );

    // Subcase C: immediate pre-ready failure alongside multiple pending tasks.
    let stop_c = Shutdown::new();
    let c1 = spawn_local(async move { Err(Error::Server(String::from("spawned bind failure"))) });
    let c2 = spawn_local(async move {
      pending::<()>().await;
      Ok(())
    });
    let res_c = timeout(
      Duration::from_secs(2),
      await_listener_li(&stop_c, vec![c1, c2]),
    )
    .await;
    let inner_c = res_c.map_err(|_| "await_listener_li stalled on pending task")?;
    assert!(
      matches!(inner_c, Err(Error::Server(ref msg)) if msg == "spawned bind failure"),
      "expected exact pre-ready Error::Server diagnostic, got: {inner_c:?}"
    );
    assert!(stop_c.hit());
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn reload_controller_defers_ready_waits_for_gate_and_inflight_stat() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let mock = MockReload::with_signal(Signal::Reload);
    let ctrl = ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: vec![OsString::from("--conf-dir"), OsString::from("/etc/anydb")],
        drain_timeout: Duration::from_secs(2),
      },
    );

    ctrl.arm()?;
    assert_eq!(mock.state.borrow().install_cnt, 1);
    assert_eq!(
      mock.state.borrow().ready_cnt,
      0,
      "READY=1 must be deferred until boot and listeners finish binding"
    );
    assert!(ctrl.notify_ready("ready")?);
    assert_eq!(mock.state.borrow().ready_cnt, 1);

    // Hold both DrainGate guard and active_inflight across poll_once_async.
    let guard = ctrl.gate().enter().expect("drain gate starts open");
    let stat = ServerStat::new();
    assert_eq!(stat.active(), 0);
    let active_inflight_cnt = Rc::new(Cell::new(1_usize));

    let inflight_drop = Rc::clone(&active_inflight_cnt);
    spawn_local(async move {
      sleep(Duration::from_millis(25)).await;
      drop(guard);
      sleep(Duration::from_millis(35)).await;
      inflight_drop.set(0);
    });

    let stop = Shutdown::new();
    let stat_chk = stat.clone();
    let inflight_poll = Rc::clone(&active_inflight_cnt);
    let inflight_reexec = Rc::clone(&active_inflight_cnt);
    let seen_inflight_at_reexec = Rc::new(Cell::new(usize::MAX));
    let seen_chk = Rc::clone(&seen_inflight_at_reexec);

    let outcome = ctrl
      .poll_once_async(
        &stop,
        move || {
          usize::try_from(stat.active())
            .unwrap_or(0)
            .saturating_add(inflight_poll.get())
        },
        move |backend, bin, args| {
          let rem = usize::try_from(stat_chk.active())
            .unwrap_or(0)
            .saturating_add(inflight_reexec.get());
          seen_chk.set(rem);
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      )
      .await;
    assert_eq!(outcome, ReloadOutcome::Reloaded);
    assert_eq!(
      seen_inflight_at_reexec.get(),
      0,
      "reexec must wait until active_inflight reaches 0"
    );
    assert_eq!(mock.state.borrow().reexec_li.len(), 1);

    // Aborting reexec must cancel DrainGate back to open.
    mock.state.borrow_mut().fail_reexec = true;
    mock.state.borrow_mut().pending = Some(Signal::Reload);
    let abort_ctrl = ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_millis(100),
      },
    );
    let aborted = abort_ctrl
      .poll_once_async(
        &stop,
        || 0,
        |backend, bin, args| {
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      )
      .await;
    assert!(
      matches!(
        aborted,
        ReloadOutcome::ReloadAborted(ref msg) if msg.contains("simulated execve failure")
      ),
      "expected simulated execve failure ReloadAborted, got: {aborted:?}"
    );
    assert!(
      !abort_ctrl.gate().is_draining(),
      "failed reexec must reopen DrainGate"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn unpinned_reexec_guard_sees_full_process_cpu_topology_from_pinned_worker() -> TestResult {
  let host_topo = PlatTopo::probe()?;
  let expected_cnt = host_topo.allowed_cpu_li().len();
  let single_cpu = host_topo.resolve_core_li(1, &Placement::Auto)?;
  assert_eq!(single_cpu.len(), 1);

  let guard = UnpinnedReexecGuard::spawn()?;
  let client = guard.client()?;

  let out_li = match run_each_resolved(&host_topo, &single_cpu, |_idx, _cpu, builder| builder, {
    let client = client.clone();
    move |_ctx| {
      let c = client.clone();
      async move { c.probe_allowed_cpu_cnt().await }
    }
  }) {
    Ok(res) => res,
    // macOS does not support OS thread CPU pinning (`ErrorKind::Unsupported`); verify via unpinned worker.
    Err(err) if cfg!(not(target_os = "linux")) && err.kind() == ErrorKind::Unsupported => {
      run_each_unpinned_with(
        1,
        |_idx, _cpu, builder| builder,
        move |_ctx| {
          let c = client.clone();
          async move { c.probe_allowed_cpu_cnt().await }
        },
      )?
    }
    Err(err) => return Err(err.into()),
  };
  assert_eq!(out_li.len(), 1);
  let probed_cnt = out_li[0].as_ref().map_err(|err| err.clone())?;
  assert_eq!(
    *probed_cnt, expected_cnt,
    "reexec thread must preserve caller's full CPU mask ({expected_cnt}) instead of pinned 1-CPU worker mask"
  );
  Ok(())
}

#[test]
fn event_loop_avoids_blocking_raw_dev_metadata_and_serves_preloaded_cache() -> TestResult {
  let dir = unique_dir("raw_dev_cache");
  let preloaded_file = dir.join("disk0.img");
  let uncached_file = dir.join("uncached.img");
  fs::write(&preloaded_file, b"raw-img")?;
  fs::write(&uncached_file, b"uncached-img")?;

  // Boot-thread role validation preloads raw_dev_cache via probe_raw_dev_sync.
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg.engine.shared.data_dir = Some(dir.clone());
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.nvme_li = vec![NvmeDeviceCfg {
    path: preloaded_file.clone(),
    io_budget_cost: 1024,
    ec_k: 1,
    ec_m: 0,
  }];
  let mask = CompiledRoleMask {
    obj: true,
    ..CompiledRoleMask {
      sql: false,
      kv: false,
      obj: false,
      s3: false,
      consensus: false,
      worker: false,
      cron: false,
      compact: false,
      dns: false,
      mail: false,
    }
  };
  let _ = validate_node_roles(&cfg, mask, &[])?;
  let raw_cache = RawDevCache::preload(&cfg.node.nvme_li);

  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    // Inside hio event loop: explicit RawDevCache hits preloaded path, `/dev/*` hits, uncached skips blocking fs::metadata.
    assert!(raw_cache.is_raw_dev_path(&preloaded_file));
    assert!(raw_cache.is_raw_dev_path(Path::new("/dev/null")));
    assert!(
      !raw_cache.is_raw_dev_path(&uncached_file),
      "uncached path inside hio event loop must not call blocking std::fs::metadata"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  // Outside hio event loop: direct sync probe sees the backing file.
  assert!(raw_cache.is_raw_dev_path(&uncached_file));
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

struct TestIdleSession;

impl IdleSession for TestIdleSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> hio_conn::Result<()> {
    Ok(())
  }
}

struct SlowCloseProto {
  started_tx: MAsyncTx<mpmc::One<()>>,
  close_rx: MAsyncRx<mpmc::One<()>>,
}

impl ProtocolServer<PlatDriver> for SlowCloseProto {
  type Conn = RawConn;
  type Idle = TestIdleSession;

  async fn handshake(
    &self,
    raw: RawConn,
    _abort: AbortToken,
  ) -> hio_conn::Result<HandshakeOutcome<Self::Conn>> {
    let _ = self.started_tx.try_send(());
    Ok(HandshakeOutcome::Conn(raw))
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let _ = self.close_rx.recv().await;
    drop(conn);
    RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: ResumedConn<Self::Idle>,
    _abort: AbortToken,
  ) -> hio_conn::Result<Self::Conn> {
    Err(hio_conn::Error::NotTcp)
  }
}

struct SlowCloseHook {
  hook_rx: MAsyncRx<mpmc::One<()>>,
}

impl CoreHook<PlatDriver, SlowCloseProto> for SlowCloseHook {
  type Lease = ();

  fn conn_accept(&self, _id: u64) -> hio_conn::Result<Self::Lease> {
    Ok(())
  }

  fn conn_started(&self, _id: u64, _conn: &mut RawConn) {}

  async fn conn_closed(&self, _id: u64) {
    let _ = self.hook_rx.recv().await;
    hio::yield_now().await;
    hio::yield_now().await;
  }
}

#[test]
fn reload_wakes_immediately_after_multistep_async_core_stat_zero() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let listener = bind_tcp("127.0.0.1:0", ListenerCfg::default())?;
    let addr = listener.tcp_addr()?;
    let (started_tx, started_rx) = mpmc::one_async::<()>();
    let (close_tx, close_rx) = mpmc::one_async::<()>();
    let (hook_tx, hook_rx) = mpmc::one_async::<()>();

    let srv_stop = Shutdown::new();
    let srv = CoreServer::build(
      listener,
      SlowCloseProto {
        started_tx,
        close_rx,
      },
      SlowCloseHook { hook_rx },
      CoreCfg::default(),
      srv_stop.clone(),
    )?;
    let stat = srv.stat();
    let srv_task = spawn_local(async move { srv.run().await });

    let client = connect_tcp("127.0.0.1", addr.port()).await?;
    let _ = timeout(Duration::from_secs(2), started_rx.recv())
      .await
      .map_err(|_| "server handshake did not start")?;
    for _ in 0..64 {
      if stat.active() == 1 {
        break;
      }
      hio::yield_now().await;
    }
    assert_eq!(stat.active(), 1);

    let stat_li = Rc::new(RefCell::new(vec![stat.clone()]));
    let mock = MockReload::with_signal(Signal::Reload);
    let ctrl = ReloadController::new(
      mock,
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_secs(5),
      },
    )
    .with_stat_li(Rc::clone(&stat_li));

    // Drive connection close and multi-step async hook_closed without parking the
    // reactor after the initial yield, so only CoreStat::publish -> notify_idle_progress
    // can wake the drain wait before the 5s drain_timeout.
    spawn_local(async move {
      hio::yield_now().await;
      hio::yield_now().await;
      let _ = close_tx.try_send(());
      hio::yield_now().await;
      hio::yield_now().await;
      hio::yield_now().await;
      let _ = hook_tx.try_send(());
    });

    let reload_stop = Shutdown::new();
    let stat_poll = stat.clone();
    let stat_reexec = stat.clone();
    let seen_active = Rc::new(Cell::new(usize::MAX));
    let seen_chk = Rc::clone(&seen_active);

    let outcome = timeout(
      Duration::from_millis(800),
      ctrl.poll_once_async(
        &reload_stop,
        move || usize::try_from(stat_poll.active()).unwrap_or(0),
        move |backend, bin, args| {
          seen_chk.set(usize::try_from(stat_reexec.active()).unwrap_or(0));
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      ),
    )
    .await
    .map_err(|_| "reload stalled waiting for CoreStat zero transition across multi-step close")?;

    assert_eq!(outcome, ReloadOutcome::Reloaded);
    assert_eq!(seen_active.get(), 0);

    drop(client);
    srv_stop.trigger();
    srv_task.await??;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn mock_runtime_multistep_handoff_and_strict_drain_timeout_no_drift() -> TestResult {
  let mock_rt = MockRuntime::new()?;
  mock_rt.block_on(Box::pin(async {
    // Subcase A: multi-step async channel handoff (> 0 -> 0) wakes immediately
    // via DrainGate::notify_idle_progress without waiting for any core park or drain_timeout.
    let ctrl_a = ReloadController::new(
      MockReload::with_signal(Signal::Reload),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_secs(10),
      },
    );
    let active_a = Rc::new(Cell::new(1_usize));
    let (hop1_tx, hop1_rx) = mpmc::one_async::<()>();
    let (hop2_tx, hop2_rx) = mpmc::one_async::<()>();
    mock_rt.spawn(async move {
      hio::yield_now().await;
      let _ = hop1_tx.try_send(());
    });
    mock_rt.spawn(async move {
      let _ = hop1_rx.recv().await;
      hio::yield_now().await;
      hio::yield_now().await;
      let _ = hop2_tx.try_send(());
    });
    let active_drop = Rc::clone(&active_a);
    let notify_gate = ctrl_a.gate().clone();
    mock_rt.spawn(async move {
      let _ = hop2_rx.recv().await;
      hio::yield_now().await;
      active_drop.set(0);
      notify_gate.notify_idle_progress();
    });

    let stop_a = Shutdown::new();
    let active_poll = Rc::clone(&active_a);
    let active_reexec = Rc::clone(&active_a);
    let seen_a = Rc::new(Cell::new(usize::MAX));
    let seen_a_chk = Rc::clone(&seen_a);
    let t0_a = now_ns();
    let out_a = timeout(
      Duration::from_millis(50),
      ctrl_a.poll_once_async(
        &stop_a,
        move || active_poll.get(),
        move |backend, bin, args| {
          seen_a_chk.set(active_reexec.get());
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      ),
    )
    .await
    .map_err(|_| "multi-step async release did not wake before timeout")?;
    assert_eq!(out_a, ReloadOutcome::Reloaded);
    assert_eq!(seen_a.get(), 0);
    assert!(
      now_ns().saturating_sub(t0_a) < 50_000_000,
      "multi-step async release should finish without advancing simulated time"
    );

    // Subcase B: under MockRuntime virtual clock, holding DrainGate for 100ms,
    // keeping active_inflight = 1, firing periodic 40ms core wakes, and holding a
    // peer core gate must strictly truncate at drain_timeout (250ms) with zero drift.
    let drain_timeout = Duration::from_millis(250);
    let ctrl_b = ReloadController::new(
      MockReload::with_signal(Signal::Reload),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout,
      },
    );
    let stop_b = Shutdown::new();
    let guard_b = ctrl_b.gate().enter().ok_or("expected open gate")?;
    mock_rt.spawn(async move {
      sleep(Duration::from_millis(100)).await;
      drop(guard_b);
    });

    let noise_done = Rc::new(Cell::new(false));
    let noise_flag = Rc::clone(&noise_done);
    mock_rt.spawn(async move {
      while !noise_flag.get() {
        sleep(Duration::from_millis(40)).await;
      }
    });

    let (drain_tx_li, mut drain_rx_li) = drain_bus(1);
    let peer_rx = drain_rx_li.pop().ok_or("missing peer drain rx")?;
    let peer_gate = DrainGate::new();
    let _peer_guard = peer_gate.enter().ok_or("expected open peer gate")?;
    spawn_core_drain_agent(peer_gate, None, peer_rx, stop_b.clone());

    let seen_b = Rc::new(Cell::new(0_usize));
    let seen_b_chk = Rc::clone(&seen_b);
    let t0_b = now_ns();
    let out_b = timeout(
      Duration::from_secs(2),
      ctrl_b.poll_once_with_peers_async(
        &stop_b,
        &drain_tx_li,
        || 1,
        move |backend, bin, args| {
          seen_b_chk.set(1);
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      ),
    )
    .await
    .map_err(|_| "MockRuntime drain_timeout drifted past outer 2s guard")?;
    noise_done.set(true);
    let elapsed_ms = now_ns().saturating_sub(t0_b) / 1_000_000;
    assert_eq!(out_b, ReloadOutcome::Reloaded);
    assert_eq!(seen_b.get(), 1);
    assert!(
      (250..=265).contains(&elapsed_ms),
      "expected MockRuntime timeout strictly truncated at 250ms, got {elapsed_ms}ms"
    );
    stop_b.trigger();
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
