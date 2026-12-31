//! Regression test for RV39_01: shard Acquire must retain active_grant_li, renew, and drain cleanly
//! even when sync_grant_topo fails persistently; IF163: a delayed drain cleanup plus a control
//! flood must not stall sibling lease renewal.

#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use hio::Runtime;
mod rv39_01_lease_topo_sync;

use core::{cell::Cell, error::Error, time::Duration};
use std::{fs, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_spi_type::ShardId;
use anydb_srv::server::node_topo::{
  M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_REMOVE_GRANT_AT_EPOCH, NodeShardCtrlCmd, SVC_TOPO,
  WireAllocIncReq, WireAllocIncResp, WireAnnounceReq, WireSyncResp, fetch_snapshot_from_seeds,
};
use hio::{
  PlatDriver, spawn_local,
  time::{sleep, timeout},
};
use hio_chan::mpmc;
use hio_rpc::{RpcClient, RpcErr, RpcResult};
use rv39_01_lease_topo_sync::proxy::{
  CtrlReplyRx, CtrlTx, FLOOD_PROBE_LI, FloodProbe, ProxyEnv, TestResult, acquire_shard,
  boot_proxy_env, connect_witness, send_drain, send_probe, unique_dir, view_lease,
};

struct FloodOutcome {
  max_inflight: usize,
  accepted_ok: u64,
  dropped: u64,
  expired_checks: u64,
  saw_blocked: bool,
}

// Sustains bounded control traffic while checking that sibling B keeps renewing.
async fn flood_control_probes(
  ctrl: &CtrlTx,
  w_rpc: &RpcClient<PlatDriver>,
  drain_done: &Rc<Cell<bool>>,
  ep_a: u64,
  ep_b: u64,
  base_seq: u64,
) -> Result<FloodOutcome, Box<dyn Error>> {
  const FLOOD_SPAN: Duration = Duration::from_millis(3_300);
  let (mut max_inflight, mut accepted_ok, mut dropped, mut expired_checks) =
    (0_usize, 0_u64, 0_u64, 0_u64);
  let (mut last_seq, mut saw_blocked) = (base_seq, false);
  let flood_t0 = Instant::now();
  loop {
    let mut pending: Vec<(FloodProbe, CtrlReplyRx)> = Vec::new();
    for _ in 0..2 {
      for probe in FLOOD_PROBE_LI {
        pending.push((probe, send_probe(ctrl, probe, ep_a, ep_b).await?));
      }
    }
    max_inflight = max_inflight.max(pending.len());
    for (probe, rx) in pending {
      let recv = timeout(Duration::from_secs(3), rx.recv())
        .await
        .map_err(|_| "control probe reply timed out")?;
      let Ok(reply) = recv else {
        dropped += 1;
        continue;
      };
      match (probe, reply) {
        (FloodProbe::DupDrain | FloodProbe::StaleDrain, Err(_)) => {}
        (FloodProbe::Acquire | FloodProbe::OnDemand, Ok(ep)) if ep == ep_b => accepted_ok += 1,
        (probe, other) => return Err(format!("unexpected probe {probe:?} -> {other:?}").into()),
      }
    }
    let view = view_lease(w_rpc, 1).await?.ok_or("B must stay leased")?;
    if (view.owner, view.epoch) != (Some(2), ep_b) {
      expired_checks += 1;
    }
    assert_eq!((view.owner, view.epoch), (Some(2), ep_b));
    assert!(view.seq >= last_seq, "B seq regressed from {last_seq}");
    last_seq = view.seq;
    if !drain_done.get() && flood_t0.elapsed() >= Duration::from_millis(600) {
      saw_blocked = true;
    }
    if flood_t0.elapsed() >= FLOOD_SPAN && drain_done.get() {
      break;
    }
    if flood_t0.elapsed() >= Duration::from_secs(20) {
      return Err("delayed drain must finish inside the flood budget".into());
    }
    sleep(Duration::from_millis(35)).await;
  }
  Ok(FloodOutcome {
    max_inflight,
    accepted_ok,
    dropped,
    expired_checks,
    saw_blocked,
  })
}

#[test]
fn rv39_01_acquire_retains_active_grant_renews_and_drains_on_sync_grant_topo_failure() -> TestResult
{
  let dw = unique_dir("witness")?;
  let dd = unique_dir("data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      witness_addr,
      data_addr: pd,
      handles,
    } = boot_proxy_env(&stop, &dw, &dd, None, 41).await?;

    // Inject persistent sync_grant_topo (`M_TOPO_SHARD_OP`) failure right after boot.
    proxy_state.borrow_mut().fail_shard_op = true;
    let base = md.topo().snapshot().await?;

    let ctrl = md.shard_ctrl_tx();
    let (tx1, rx1) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: tx1,
      })
      .await
      .map_err(|_| "send shard acquire control command failed")?;
    let acq_ep = rx1
      .recv()
      .await
      .map_err(|_| "receive shard acquire reply failed")?
      .map_err(|err| {
        format!("acquire must commit active_grant_li even when sync_grant_topo fails: {err}")
      })?;
    assert_eq!(md.lookup_shard_owner(0).await, Some(0));
    assert_eq!(md.topo().snapshot().await?, base);

    timeout(Duration::from_secs(2), async {
      while proxy_state.borrow().shard_op_fail_cnt < 2 {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await?;
    assert!(
      proxy_state.borrow().shard_op_fail_cnt >= 2,
      "expected background sync_grant_topo to hit injected failure >= 2 times, got {}",
      proxy_state.borrow().shard_op_fail_cnt
    );
    assert_eq!(proxy_state.borrow().publish_cnt, 1);

    // Second Acquire must hit active_grant_li without re-acquiring a new epoch on witness.
    let (tx2, rx2) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: tx2,
      })
      .await
      .map_err(|_| "send second shard acquire control command failed")?;
    let acq_ep_2 = rx2
      .recv()
      .await
      .map_err(|_| "receive second shard acquire reply failed")?
      .map_err(|err| format!("second acquire must reuse active_grant_li: {err}"))?;
    assert_eq!(acq_ep_2, acq_ep);
    assert_eq!(proxy_state.borrow().publish_cnt, 1);

    // Wait past TTL/3 (5s) and verify witness lease was actively renewed (no silent expiry).
    sleep(Duration::from_millis(5_400)).await;
    assert!(
      proxy_state.borrow().renew_cnt >= 1,
      "active_grant_li must emit witness renew despite initial sync_grant_topo failure"
    );
    let (view_ep, w_rpc) = connect_witness(witness_addr, 43).await?;
    let lv = view_lease(&w_rpc, 0)
      .await?
      .ok_or("witness lease view must carry a lease entry")?;
    assert_eq!(lv.owner, Some(2));
    assert_eq!(lv.epoch, acq_ep);
    assert!(lv.seq >= 2, "expected seq >= 2 after renew, got {}", lv.seq);

    // The data endpoint remains readable but cannot fork the witness history.
    let data_rpc = RpcClient::new(view_ep.connect(pd).await?);
    let deadline = Some(Duration::from_secs(2));
    let alloc: RpcResult<WireAllocIncResp> = data_rpc
      .unary(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &WireAllocIncReq::default(),
        deadline,
      )
      .await;
    let announce: RpcResult<WireSyncResp> = data_rpc
      .unary(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &WireAnnounceReq::default(),
        deadline,
      )
      .await;
    assert!(matches!(
      alloc,
      Err(RpcErr::Status { code: 503, .. } | RpcErr::Overloaded)
    ));
    assert!(matches!(
      announce,
      Err(RpcErr::Status { code: 503, .. } | RpcErr::Overloaded)
    ));
    assert_eq!(fetch_snapshot_from_seeds(&[pd], 0).await?, base);
    assert_eq!(fetch_snapshot_from_seeds(&[witness_addr], 0).await?, base);

    // No new acquire or business request wakes the failed publication.
    proxy_state.borrow_mut().fail_shard_op = false;
    let await_epoch = async |epoch: u64| {
      timeout(Duration::from_secs(4), async {
        loop {
          let snap = md.topo().snapshot().await.unwrap();
          if snap
            .1
            .shard_override_li
            .iter()
            .any(|(sid, ov, ..)| sid.0 == 0 && ov.owner.0 == 2 && ov.epoch.0 == epoch)
          {
            break snap;
          }
          sleep(Duration::from_millis(10)).await;
        }
      })
      .await
    };
    assert_eq!(
      await_epoch(acq_ep).await?,
      fetch_snapshot_from_seeds(&[witness_addr], 0).await?
    );
    let (dtx, drx) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Drain {
        shard_id: 0,
        expected_owner: 2,
        expected_epoch: acq_ep,
        reply: dtx,
      })
      .await
      .map_err(|_| "send shard drain control command failed")?;
    let drained_ep = drx
      .recv()
      .await
      .map_err(|_| "receive shard drain reply failed")?
      .map_err(|err| format!("drain must find grant in active_grant_li: {err}"))?;
    assert_eq!(drained_ep, acq_ep);
    assert_eq!(proxy_state.borrow().revoke_cnt, 1);
    assert!(proxy_state.borrow().shard_op_ok_cnt >= 1);

    // Re-acquire after Drain now allocates a higher epoch and completes seed topo sync cleanly.
    let (tx3, rx3) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: tx3,
      })
      .await
      .map_err(|_| "send shard re-acquire control command failed")?;
    let acq_ep_3 = rx3
      .recv()
      .await
      .map_err(|_| "receive shard re-acquire reply failed")?
      .map_err(|err| format!("re-acquire must return a new epoch: {err}"))?;
    assert!(acq_ep_3 > acq_ep);
    let reacquired = await_epoch(acq_ep_3).await?;
    assert!(proxy_state.borrow().shard_op_ok_cnt >= 2);
    let delayed = proxy_state.borrow().delayed_remove.expect("guarded drain");
    assert_eq!(
      (delayed.owner, delayed.epoch, delayed.remove),
      (2, acq_ep, true)
    );
    let _: WireSyncResp = w_rpc
      .unary(SVC_TOPO, M_TOPO_REMOVE_GRANT_AT_EPOCH, &delayed, deadline)
      .await?;
    assert_eq!(
      fetch_snapshot_from_seeds(&[witness_addr], 0).await?,
      reacquired
    );

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
  Ok(())
}

#[test]
fn if163_blocked_revoke_keeps_sibling_renewal_under_ctrl_flood() -> TestResult {
  let dw = unique_dir("if163-revoke-witness")?;
  let dd = unique_dir("if163-revoke-data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      witness_addr,
      handles,
      ..
    } = boot_proxy_env(&stop, &dw, &dd, Some(1_000), 91).await?;

    let ctrl = md.shard_ctrl_tx();
    let ep_a = acquire_shard(&ctrl, 0).await?;
    proxy_state.borrow_mut().watched_shard = Some(1);
    let ep_b = acquire_shard(&ctrl, 1).await?;
    let (_view_ep, w_rpc) = connect_witness(witness_addr, 93).await?;

    timeout(Duration::from_secs(4), async {
      while proxy_state.borrow().watched_renew_ok_cnt == 0 {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "sibling B must renew before blocking A revoke")?;
    timeout(Duration::from_secs(4), async {
      while !matches!(
        md.topo().shard_owner(ShardId::new(1)).await,
        Ok(Some((owner, Some(epoch)))) if owner.0 == 2 && epoch.0 == ep_b
      ) {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "shard 1 grant must reach local topology")?;

    let b_baseline = view_lease(&w_rpc, 1).await?.ok_or("missing B baseline")?;
    assert_eq!((b_baseline.owner, b_baseline.epoch), (Some(2), ep_b));
    let base_renew_cnt = proxy_state.borrow().watched_renew_ok_cnt;
    proxy_state.borrow_mut().delay_revoke_shard = Some((0, Duration::from_millis(2_400)));

    let drx = send_drain(&ctrl, 0, ep_a).await?;
    let drain_done = Rc::new(Cell::new(false));
    let (dflag, drain_t0) = (Rc::clone(&drain_done), Instant::now());
    let drain_task = spawn_local(async move {
      let res = match drx.recv().await {
        Ok(Ok(epoch)) => Ok(epoch),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(String::from("shard 0 drain reply lost")),
      };
      dflag.set(true);
      (res, drain_t0.elapsed())
    });
    let dup_rx = send_drain(&ctrl, 0, ep_a).await?;
    let dup_reply = timeout(Duration::from_secs(1), dup_rx.recv())
      .await
      .map_err(|_| "duplicate drain must answer while A revoke is delayed")?
      .map_err(|_| "duplicate drain reply lost")?;
    assert!(
      dup_reply.is_err(),
      "in-flight drain must reject duplicate request"
    );

    let out = flood_control_probes(&ctrl, &w_rpc, &drain_done, ep_a, ep_b, b_baseline.seq).await?;
    assert!(
      out.saw_blocked,
      "drain reply must stay pending while A revoke is delayed"
    );
    let (drain_res, drain_elapsed) = drain_task.await.map_err(|_| "drain task died")?;
    let drained = drain_res.map_err(|err| format!("delayed drain failed: {err}"))?;
    assert_eq!(drained, ep_a);
    assert!(
      drain_elapsed >= Duration::from_millis(1_800),
      "{drain_elapsed:?}"
    );
    let b_end = view_lease(&w_rpc, 1)
      .await?
      .ok_or("B must survive blocked A revoke")?;
    assert_eq!((b_end.owner, b_end.epoch), (Some(2), ep_b));
    assert!(
      b_end.seq >= b_baseline.seq + 6,
      "B seq {} baseline {}",
      b_end.seq,
      b_baseline.seq
    );
    assert_eq!((out.expired_checks, out.dropped), (0, 0));
    assert!(out.accepted_ok > 0);
    assert!(
      out.max_inflight <= 16,
      "max in-flight probes {}",
      out.max_inflight
    );
    assert_eq!(proxy_state.borrow().watched_expired_cnt, 0);
    assert!(proxy_state.borrow().watched_renew_ok_cnt >= base_renew_cnt + 6);
    assert_eq!(proxy_state.borrow().revoke_cnt, 1);

    proxy_state.borrow_mut().delay_revoke_shard = None;
    let old_ep_retry = send_drain(&ctrl, 0, ep_a)
      .await?
      .recv()
      .await
      .map_err(|_| "stale retry reply lost")?;
    assert!(old_ep_retry.is_err());
    let ep_a2 = acquire_shard(&ctrl, 0).await?;
    assert!(ep_a2 > ep_a);
    let stale_after_reacq = send_drain(&ctrl, 0, ep_a)
      .await?
      .recv()
      .await
      .map_err(|_| "stale after reacquire reply lost")?;
    assert!(stale_after_reacq.is_err());

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
  Ok(())
}

#[test]
fn if163_topo_sync_delay_keeps_sibling_renewal_under_ctrl_flood() -> TestResult {
  let dw = unique_dir("if163-topo-witness")?;
  let dd = unique_dir("if163-topo-data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      witness_addr,
      handles,
      ..
    } = boot_proxy_env(&stop, &dw, &dd, Some(1_000), 101).await?;

    let ctrl = md.shard_ctrl_tx();
    let ep_a = acquire_shard(&ctrl, 0).await?;
    proxy_state.borrow_mut().watched_shard = Some(1);
    let ep_b = acquire_shard(&ctrl, 1).await?;
    let (_view_ep, w_rpc) = connect_witness(witness_addr, 103).await?;

    timeout(Duration::from_secs(4), async {
      while proxy_state.borrow().watched_renew_ok_cnt == 0 {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "sibling B must renew before delaying A topo sync")?;
    timeout(Duration::from_secs(4), async {
      while !matches!(
        md.topo().shard_owner(ShardId::new(1)).await,
        Ok(Some((owner, Some(epoch)))) if owner.0 == 2 && epoch.0 == ep_b
      ) {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "shard 1 grant must reach local topology")?;

    let b_baseline = view_lease(&w_rpc, 1).await?.ok_or("missing B baseline")?;
    assert_eq!((b_baseline.owner, b_baseline.epoch), (Some(2), ep_b));
    let base_renew_cnt = proxy_state.borrow().watched_renew_ok_cnt;
    proxy_state.borrow_mut().delay_topo_shard = Some((0, Duration::from_millis(2_400)));

    let drx = send_drain(&ctrl, 0, ep_a).await?;
    let drain_done = Rc::new(Cell::new(false));
    let (dflag, drain_t0) = (Rc::clone(&drain_done), Instant::now());
    let drain_task = spawn_local(async move {
      let res = match drx.recv().await {
        Ok(Ok(epoch)) => Ok(epoch),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(String::from("shard 0 drain reply lost")),
      };
      dflag.set(true);
      (res, drain_t0.elapsed())
    });

    let out = flood_control_probes(&ctrl, &w_rpc, &drain_done, ep_a, ep_b, b_baseline.seq).await?;
    assert!(
      out.saw_blocked,
      "drain reply must stay pending while A topo sync is delayed"
    );
    let (drain_res, drain_elapsed) = drain_task.await.map_err(|_| "drain task died")?;
    let drained = drain_res.map_err(|err| format!("topo-delayed drain failed: {err}"))?;
    assert_eq!(drained, ep_a);
    assert!(
      drain_elapsed >= Duration::from_millis(1_800),
      "{drain_elapsed:?}"
    );
    let b_end = view_lease(&w_rpc, 1)
      .await?
      .ok_or("B must survive delayed A topo sync")?;
    assert_eq!((b_end.owner, b_end.epoch), (Some(2), ep_b));
    assert!(
      b_end.seq >= b_baseline.seq + 6,
      "B seq {} baseline {}",
      b_end.seq,
      b_baseline.seq
    );
    assert_eq!((out.expired_checks, out.dropped), (0, 0));
    assert!(out.accepted_ok > 0);
    assert!(
      out.max_inflight <= 16,
      "max in-flight probes {}",
      out.max_inflight
    );
    assert_eq!(proxy_state.borrow().watched_expired_cnt, 0);
    assert!(proxy_state.borrow().watched_renew_ok_cnt >= base_renew_cnt + 6);
    assert_eq!(proxy_state.borrow().revoke_cnt, 1);

    proxy_state.borrow_mut().delay_topo_shard = None;
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
  Ok(())
}

#[test]
fn if163_delayed_drain_cleanup_and_ctrl_flood_preserve_sibling_lease_renewal() -> TestResult {
  const FLOOD_MIN: Duration = Duration::from_millis(3_600);
  const MIN_DRAIN: Duration = Duration::from_millis(1_800);
  let dw = unique_dir("if163-witness")?;
  let dd = unique_dir("if163-data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      witness_addr,
      handles,
      ..
    } = boot_proxy_env(&stop, &dw, &dd, Some(1_000), 51).await?;

    let ctrl = md.shard_ctrl_tx();
    let ep_a = acquire_shard(&ctrl, 0).await?;
    // Watch shard 1 from before its publish so exactly one publish is counted.
    proxy_state.borrow_mut().watched_shard = Some(1);
    let ep_b = acquire_shard(&ctrl, 1).await?;

    let (_view_ep, w_rpc) = connect_witness(witness_addr, 53).await?;
    let b_init = view_lease(&w_rpc, 1).await?.ok_or("no grant")?;
    assert_eq!((b_init.owner, b_init.epoch), (Some(2), ep_b));
    // On-demand probes only pass once the sibling grant is in local topology.
    timeout(Duration::from_secs(5), async {
      while !matches!(
        md.topo().shard_owner(ShardId::new(1)).await,
        Ok(Some((owner, Some(epoch)))) if owner.0 == 2 && epoch.0 == ep_b
      ) {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "shard 1 grant must reach local topology")?;

    // Cleanup of the retiring shard is delayed on the revoke and the topo removal.
    proxy_state.borrow_mut().delay_cleanup_shard = Some((0, Duration::from_millis(2_000)));
    let drain_done = Rc::new(Cell::new(false));
    let (dflag, drain_t0) = (Rc::clone(&drain_done), Instant::now());
    let drx = send_drain(&ctrl, 0, ep_a).await?;
    let drain_task = spawn_local(async move {
      let res = match drx.recv().await {
        Ok(Ok(epoch)) => Ok(epoch),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(String::from("shard 0 drain reply lost")),
      };
      dflag.set(true);
      (res, drain_t0.elapsed())
    });

    let (mut max_inflight, mut total_accepted) = (0_usize, 0_u64);
    let (mut dropped_replies, mut dup_drain_err_cnt, mut expired_checks) = (0_u64, 0_u64, 0_u64);
    let (mut last_seq, mut mid_seq, mut round) = (b_init.seq, b_init.seq, 0_u64);
    let flood_t0 = Instant::now();
    loop {
      let mut pending: Vec<(FloodProbe, CtrlReplyRx)> = Vec::new();
      for _ in 0..2 {
        for probe in FLOOD_PROBE_LI {
          pending.push((probe, send_probe(&ctrl, probe, ep_a, ep_b).await?));
        }
      }
      max_inflight = max_inflight.max(pending.len());
      for (probe, rx) in pending {
        let Ok(reply) = rx.recv().await else {
          dropped_replies += 1;
          continue;
        };
        match (probe, reply) {
          (FloodProbe::DupDrain, Err(_)) => dup_drain_err_cnt += 1,
          (FloodProbe::StaleDrain, Err(_)) => {}
          (FloodProbe::Acquire | FloodProbe::OnDemand, Ok(ep)) if ep == ep_b => total_accepted += 1,
          (probe, reply) => return Err(format!("bad reply {probe:?}: {reply:?}").into()),
        }
      }
      round += 1;
      if round % 4 == 0 {
        let view = view_lease(&w_rpc, 1).await?.ok_or("lease view must stay")?;
        expired_checks += u64::from((view.owner, view.epoch) != (Some(2), ep_b));
        assert!(view.seq >= last_seq, "seq went back {last_seq}");
        last_seq = view.seq;
        if !drain_done.get() {
          mid_seq = view.seq;
        }
      }
      let elapsed = flood_t0.elapsed();
      if elapsed >= FLOOD_MIN && drain_done.get() {
        break;
      }
      if elapsed >= Duration::from_secs(20) {
        return Err("shard 0 drain must finish inside the flood budget".into());
      }
      sleep(Duration::from_millis(35)).await;
    }

    let (drain_res, drain_elapsed) = drain_task.await.map_err(|_| "drain task died")?;
    let drained = drain_res.map_err(|err| format!("shard 0 drain failed: {err}"))?;
    assert_eq!(drained, ep_a);
    assert!(drain_elapsed >= MIN_DRAIN, "{drain_elapsed:?}");
    let b_view = view_lease(&w_rpc, 1).await?.ok_or("shard 1 must survive")?;
    assert_eq!((b_view.owner, b_view.epoch), (Some(2), ep_b));
    assert!(mid_seq > b_init.seq, "mid seq {mid_seq} vs {}", b_init.seq);
    assert!(b_view.seq >= b_init.seq + 6, "{b_view:?}");
    assert_eq!((expired_checks, dropped_replies), (0, 0));
    assert!(dup_drain_err_cnt > 0 && total_accepted > 0);
    assert!(max_inflight <= 16, "max in-flight probes {max_inflight}");
    assert_eq!(proxy_state.borrow().watched_publish_cnt, 1);
    assert_eq!(proxy_state.borrow().watched_expired_cnt, 0);
    assert!(proxy_state.borrow().watched_renew_ok_cnt >= 6);

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
  Ok(())
}
