use core::{cell::RefCell, time::Duration};
use std::{
  error, fs, io,
  path::{Path, PathBuf},
  rc::Rc,
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_srv::{
  reload::{
    ReloadCfg, ReloadController, ReloadOutcome, ReloadWatcherCtx, arm_reload_watcher, drain_bus,
    resolve_reexec_bin_from, run_reload_watcher_loop, spawn_core_drain_agent, strip_deleted_suffix,
    usable_bin_path,
  },
  server::bootstrap::stop_bus,
};
use hio::{MockRuntime, Runtime, rt::run_each_unpinned_with, signal::Control};
use hio_chan::mpmc;
use hio_conn::CoreStat as ServerStat;
use hio_exec::{sleep, timeout};
use hio_trait::{SignalKind, SignalSet};
use sd_reload::{
  DrainGate, Error as ReloadErr, GracefulReload, Signal, resolve_reexec_bin as shared_resolve_bin,
  resolve_reexec_bin_from as shared_resolve_bin_from,
};

use crate::common::{MockReload, MockState, TestResult, unique_dir};

#[test]
fn multicore_reload_drains_peer_core_gate_and_cancels_on_abort() -> TestResult {
  let (drain_tx_li, mut drain_rx_li) = drain_bus(1);
  let peer_rx = drain_rx_li.pop().ok_or("missing peer drain rx")?;
  let (rx_slot_tx, rx_slot_rx) = mpmc::one_async();
  let _ = rx_slot_tx.try_send(peer_rx);
  let (tx_slot_tx, tx_slot_rx) = mpmc::one_async();
  let _ = tx_slot_tx.try_send(drain_tx_li);
  let (held_tx, held_rx) = mpmc::one_async::<()>();
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let (peer_released_tx, peer_released_rx) = mpmc::one_async::<()>();
  let (reexec_saw_tx, reexec_saw_rx) = mpmc::one_async::<bool>();
  let (peer_reopened_tx, peer_reopened_rx) = mpmc::one_async::<bool>();

  let outcome_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let rx_slot_rx = rx_slot_rx.clone();
      let tx_slot_rx = tx_slot_rx.clone();
      let held_tx = held_tx.clone();
      let held_rx = held_rx.clone();
      let done_tx = done_tx.clone();
      let done_rx = done_rx.clone();
      let peer_released_tx = peer_released_tx.clone();
      let peer_released_rx = peer_released_rx.clone();
      let reexec_saw_tx = reexec_saw_tx.clone();
      let peer_reopened_tx = peer_reopened_tx.clone();

      async move {
        if ctx.core_idx == 1 {
          let rx = rx_slot_rx.try_recv().map_err(|e| e.to_string())?;
          let gate = DrainGate::new();
          let stop = Shutdown::new();
          spawn_core_drain_agent(gate.clone(), None, rx, stop.clone());
          let guard = gate.enter().ok_or_else(|| String::from("gate closed"))?;
          let _ = held_tx.try_send(());

          let mut deadline_entered = false;
          for _ in 0..40 {
            if gate.enter().is_none() {
              deadline_entered = true;
              break;
            }
            sleep(Duration::from_millis(5)).await;
          }
          if !deadline_entered {
            return Err(String::from("peer core gate never entered drain state"));
          }
          sleep(Duration::from_millis(35)).await;
          let _ = peer_released_tx.try_send(());
          drop(guard);

          let _ = done_rx.recv().await;
          let mut gate_reopened = false;
          for _ in 0..40 {
            if gate.enter().is_some() {
              gate_reopened = true;
              break;
            }
            sleep(Duration::from_millis(5)).await;
          }
          let _ = peer_reopened_tx.try_send(gate_reopened);
          stop.trigger();
          return Ok(());
        }

        let core_drain_tx = tx_slot_rx.try_recv().map_err(|e| e.to_string())?;
        let _ = held_rx.recv().await;
        let state = Rc::new(RefCell::new(MockState::default()));
        let mock = MockReload {
          state: Rc::clone(&state),
        };
        let ctrl = ReloadController::new(
          mock.clone(),
          ReloadCfg {
            bin_path: PathBuf::from("/opt/bin/anydbd"),
            arg_li: Vec::new(),
            drain_timeout: Duration::from_secs(1),
          },
        );
        state.borrow_mut().pending = Some(Signal::Reload);
        let stop = Shutdown::new();
        let outcome1 = ctrl
          .poll_once_with_peers_async(
            &stop,
            &core_drain_tx,
            || 0,
            |backend, bin, args| {
              let _ = reexec_saw_tx.try_send(peer_released_rx.try_recv().is_ok());
              let backend = backend.clone();
              let bin = bin.to_path_buf();
              let args = args.to_vec();
              async move { backend.reexec(&bin, &args) }
            },
          )
          .await;
        if outcome1 != ReloadOutcome::Reloaded {
          return Err(format!("expected Reloaded, got {outcome1:?}"));
        }

        state.borrow_mut().pending = Some(Signal::Reload);
        let outcome2 = ctrl
          .poll_once_with_peers_async(
            &stop,
            &core_drain_tx,
            || 0,
            |_, _, _| async { Err(ReloadErr::Io(io::Error::other("simulated reexec failure"))) },
          )
          .await;
        if !matches!(
          outcome2,
          ReloadOutcome::ReloadAborted(ref msg) if msg.contains("simulated reexec failure")
        ) {
          return Err(format!("expected ReloadAborted, got {outcome2:?}"));
        }
        let _ = done_tx.try_send(());
        Ok(())
      }
    },
  )?;
  for outcome in outcome_li {
    outcome?;
  }
  assert!(
    reexec_saw_rx.try_recv().unwrap_or(false),
    "core 0 reexec ran before peer worker core DrainGate drained"
  );
  assert!(
    peer_reopened_rx.try_recv().unwrap_or(false),
    "peer worker core DrainGate was not reopened after CancelDrain on reexec failure"
  );
  Ok(())
}

#[test]
fn deleted_exe_suffix_stripping_and_resolve_reexec_bin() -> TestResult {
  let dir = unique_dir("deleted_exe");
  let live_bin = dir.join("anydbd");
  fs::write(&live_bin, b"#!/bin/sh\nexit 0\n")?;
  let deleted_path = PathBuf::from(format!("{} (deleted)", live_bin.display()));
  let missing_deleted = PathBuf::from(format!("{} (deleted)", dir.join("missing").display()));
  let fallback = Path::new("/opt/bin/anydbd");

  assert_eq!(
    strip_deleted_suffix(&deleted_path).as_deref(),
    Some(live_bin.as_path())
  );
  assert_eq!(strip_deleted_suffix(&live_bin), None);
  assert_eq!(
    usable_bin_path(deleted_path.clone()).as_deref(),
    Some(live_bin.as_path())
  );
  assert_eq!(usable_bin_path(missing_deleted.clone()), None);

  #[cfg(unix)]
  {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    let non_utf8_deleted = Path::new(OsStr::from_bytes(b"/tmp/anydb_\xff_bin (deleted)"));
    let stripped =
      strip_deleted_suffix(non_utf8_deleted).ok_or("expected non-UTF-8 (deleted) path to strip")?;
    assert_eq!(stripped.as_os_str().as_bytes(), b"/tmp/anydb_\xff_bin");
  }

  let resolved = resolve_reexec_bin_from(
    None,
    Some(PathBuf::from("anydbd")),
    Some(deleted_path.clone()),
    fallback,
  );
  assert_eq!(resolved, live_bin);

  let fallback_resolved = resolve_reexec_bin_from(
    None,
    Some(PathBuf::from("missing_bin")),
    Some(missing_deleted),
    fallback,
  );
  assert_eq!(fallback_resolved, fallback);

  // Verify shared `sd_reload` entrypoints used by both `anydbd` and `anydb-compactd` agree.
  assert_eq!(
    shared_resolve_bin_from(
      None,
      Some(PathBuf::from("anydbd")),
      Some(deleted_path.clone()),
      fallback
    ),
    live_bin
  );
  let shared_cli_bin = shared_resolve_bin(Some(deleted_path), fallback);
  assert_eq!(shared_cli_bin, live_bin);

  let env_cfg = ReloadCfg::from_env(Duration::from_millis(250));
  assert_eq!(env_cfg.drain_timeout, Duration::from_millis(250));
  assert!(
    env_cfg.bin_path.is_file(),
    "ReloadCfg::from_env resolved non-existent path: {}",
    env_cfg.bin_path.display()
  );

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn congested_drain_bus_coalesces_begin_and_cancel_without_sticking_gate() -> TestResult {
  // Phase A: Burst of >4 BeginDrain/CancelDrain commands prior to worker start must coalesce
  // to authoritative Open state without dropping the trailing CancelDrain.
  let (tx_li, mut rx_li) = drain_bus(1);
  let peer_rx = rx_li.pop().ok_or("missing peer drain rx")?;
  let peer_tx = tx_li[0].clone();

  for _ in 0..20 {
    let _rx = peer_tx.begin_drain(Instant::now() + Duration::from_secs(1));
  }
  peer_tx.cancel_drain();
  let _rx2 = peer_tx.begin_drain(Instant::now() + Duration::from_secs(1));
  peer_tx.cancel_drain();

  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let gate = DrainGate::new();
    let stop = Shutdown::new();
    spawn_core_drain_agent(gate.clone(), None, peer_rx, stop.clone());
    hio::yield_now().await;
    sleep(Duration::from_millis(15)).await;
    assert!(
      !gate.is_draining(),
      "peer gate stayed draining after coalesced burst ending in CancelDrain"
    );

    // Phase B: Preempt active draining wait (DrainGuard + ServerStat active > 0) with rapid
    // CancelDrain -> BeginDrain -> CancelDrain; worker must converge back to Open cleanly.
    let guard = gate.enter().ok_or("expected open gate")?;
    let stat = ServerStat::new();
    let stat_li = Rc::new(RefCell::new(vec![stat]));
    let (tx_li_b, mut rx_li_b) = drain_bus(1);
    let rx_b = rx_li_b.pop().ok_or("missing phase B drain rx")?;
    let tx_b = tx_li_b[0].clone();
    let gate_b = DrainGate::new();
    let stop_b = Shutdown::new();
    let _guard_b = gate_b.enter().ok_or("expected phase B open gate")?;
    spawn_core_drain_agent(gate_b.clone(), Some(stat_li), rx_b, stop_b.clone());

    let reply_rx = tx_b.begin_drain(Instant::now() + Duration::from_secs(2));
    for _ in 0..40 {
      if gate_b.is_draining() {
        break;
      }
      sleep(Duration::from_millis(2)).await;
    }
    assert!(gate_b.is_draining(), "phase B gate never entered drain");

    for _ in 0..10 {
      let _superseded = tx_b.begin_drain(Instant::now() + Duration::from_secs(2));
      tx_b.cancel_drain();
    }
    let _ = reply_rx.await;
    sleep(Duration::from_millis(15)).await;
    assert!(
      !gate_b.is_draining(),
      "phase B gate remained stuck draining after CancelDrain preemption"
    );
    drop(_guard_b);
    drop(guard);

    // Phase C: Dropped worker DrainRx must not stall poll_once_with_peers_async up to drain_timeout.
    let (tx_li_c, rx_li_c) = drain_bus(1);
    drop(rx_li_c);
    assert!(!tx_li_c[0].is_alive());
    let mock = MockReload::with_signal(Signal::Reload);
    let ctrl = ReloadController::new(
      mock,
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_secs(5),
      },
    );
    let started = Instant::now();
    let out = ctrl
      .poll_once_with_peers_async(&stop, &tx_li_c, || 0, |_, _, _| async { Ok(()) })
      .await;
    assert_eq!(out, ReloadOutcome::Reloaded);
    assert!(
      started.elapsed() < Duration::from_secs(1),
      "dead peer DrainRx delayed reload wait by {:?}",
      started.elapsed()
    );

    stop_b.trigger();
    stop.trigger();
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn event_driven_reload_watcher_stays_tickless_and_handles_control_events() -> TestResult {
  // Real runtime check: arm_reload_watcher stays idle across >3x old 100ms window and stops promptly.
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (stop_tx_li, _stop_rx_li) = stop_bus(1);
    let (drain_tx_li, _drain_rx_li) = drain_bus(1);
    let handle = arm_reload_watcher(
      stop.clone(),
      stop_tx_li,
      drain_tx_li,
      Duration::from_millis(100),
      None,
      None,
    );
    sleep(Duration::from_millis(320)).await;
    assert!(!handle.gate().is_draining());
    assert!(!stop.hit());
    stop.trigger();
    hio::yield_now().await;
  }));

  // Deterministic MockRuntime check: 0 idle wakeups across 5s sleep + ReloadAborted/Reloaded/Shutdown.
  let mock_rt = MockRuntime::new()?;
  let driver = Rc::clone(mock_rt.driver());
  driver.set_signal_cap(SignalSet::ALL);

  mock_rt.block_on(Box::pin(async {
    let sig_ctrl = Control::open(Rc::clone(&driver))?;
    let mock = MockReload::default();
    let ctrl = Rc::new(ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_millis(500),
      },
    ));
    let stop = Shutdown::new();
    let (stop_tx_li, _stop_rx_li) = stop_bus(1);
    let (drain_tx_li, mut drain_rx_li) = drain_bus(1);
    let peer_rx = drain_rx_li.pop().ok_or("missing mock peer drain rx")?;
    let peer_gate = DrainGate::new();
    spawn_core_drain_agent(peer_gate.clone(), None, peer_rx, stop.clone());

    let watcher_ctrl = Rc::clone(&ctrl);
    let watcher_stop = stop.clone();
    let watcher = mock_rt.spawn(async move {
      let ctx = ReloadWatcherCtx {
        stop: &watcher_stop,
        stop_tx_li: &stop_tx_li,
        drain_tx_li: &drain_tx_li,
        stat_li: None,
      };
      run_reload_watcher_loop(&watcher_ctrl, sig_ctrl, ctx, |backend, bin, args| {
        let backend = backend.clone();
        let bin = bin.to_path_buf();
        let args = args.to_vec();
        async move { backend.reexec(&bin, &args) }
      })
      .await;
    });
    hio::yield_now().await;
    let _ = driver.take_wake_cnt();

    // Idle for 5 simulated seconds: zero spurious signal-watcher wakes or reload actions.
    sleep(Duration::from_secs(5)).await;
    assert_eq!(
      driver.take_wake_cnt(),
      0,
      "event-driven reload watcher caused idle wakeups"
    );
    assert_eq!(mock.state.borrow().reloading_cnt, 0);
    assert!(!ctrl.gate().is_draining());
    assert!(!peer_gate.is_draining());

    // Simulate failed reload -> watcher aborts reload, cancels peer gate, and stays alive.
    mock.state.borrow_mut().fail_reexec = true;
    driver.inject_signal(SignalKind::Hangup);
    hio::yield_now().await;
    sleep(Duration::from_millis(10)).await;
    assert_eq!(mock.state.borrow().reloading_cnt, 1);
    assert_eq!(mock.state.borrow().reexec_li.len(), 1);
    assert!(!ctrl.gate().is_draining());
    assert!(!peer_gate.is_draining());

    // Simulate successful reload -> watcher invokes reexec and terminates cleanly.
    mock.state.borrow_mut().fail_reexec = false;
    driver.inject_signal(SignalKind::Hangup);
    timeout(Duration::from_secs(1), watcher)
      .await
      .map_err(|_| "watcher did not exit after successful reload")??;
    assert_eq!(mock.state.borrow().reloading_cnt, 2);
    assert_eq!(mock.state.borrow().reexec_li.len(), 2);
    stop.trigger();

    // Second watcher verifies ControlEvent::Shutdown triggers stop latch & stop_tx fanout.
    let sig_ctrl2 = Control::open(Rc::clone(&driver))?;
    let mock2 = MockReload::default();
    let ctrl2 = Rc::new(ReloadController::new(
      mock2.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_millis(500),
      },
    ));
    let stop2 = Shutdown::new();
    let (stop_tx_li2, mut stop_rx_li2) = stop_bus(1);
    let stop_rx2 = stop_rx_li2.pop().ok_or("missing stop_rx2")?;
    let watcher_ctrl2 = Rc::clone(&ctrl2);
    let watcher_stop2 = stop2.clone();
    let watcher2 = mock_rt.spawn(async move {
      let ctx = ReloadWatcherCtx {
        stop: &watcher_stop2,
        stop_tx_li: &stop_tx_li2,
        drain_tx_li: &[],
        stat_li: None,
      };
      run_reload_watcher_loop(&watcher_ctrl2, sig_ctrl2, ctx, |_, _, _| async { Ok(()) }).await;
    });
    hio::yield_now().await;
    driver.inject_signal(SignalKind::Terminate);
    timeout(Duration::from_secs(1), watcher2)
      .await
      .map_err(|_| "watcher did not exit on shutdown event")??;
    assert_eq!(mock2.state.borrow().stopping_cnt, 1);
    assert!(stop2.hit());
    assert_eq!(stop_rx2.try_recv(), Ok(()));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
