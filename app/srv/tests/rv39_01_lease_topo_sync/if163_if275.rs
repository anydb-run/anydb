use core::{error::Error, time::Duration};
use std::{fs, time::Instant};

use anydb_net::Shutdown;
use anydb_spi_type::ShardId;
use hio::{
  Runtime,
  time::{sleep, timeout},
};

use super::proxy::{
  FLOOD_PROBE_LI, FloodProbe, ProxyEnv, TestResult, acquire_shard, boot_proxy_env, connect_witness,
  send_drain, send_probe, unique_dir, view_lease,
};

#[test]
fn if163_revoke_isolation_vs_topo_delay_and_cancel_invalidates_old_epoch() -> TestResult {
  const FLOOD_SPAN: Duration = Duration::from_millis(3_300);
  let dw = unique_dir("if163-iso-witness")?;
  let dd = unique_dir("if163-iso-data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      witness_addr,
      handles,
      ..
    } = boot_proxy_env(&stop, &dw, &dd, Some(1_000), 61).await?;

    let ctrl = md.shard_ctrl_tx();
    let ep_a = acquire_shard(&ctrl, 0).await?;
    proxy_state.borrow_mut().watched_shard = Some(1);
    let ep_b = acquire_shard(&ctrl, 1).await?;
    let (_view_ep, w_rpc) = connect_witness(witness_addr, 63).await?;

    // Wait until sibling B completes at least one healthy renewal before injecting delays on A.
    timeout(Duration::from_secs(4), async {
      while proxy_state.borrow().watched_renew_ok_cnt == 0 {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "sibling B must renew cleanly before control delay checks")?;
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

    // Baseline: delay only shard A topo removal while allowing A's revoke to proceed immediately.
    let b_before_topo = view_lease(&w_rpc, 1).await?.ok_or("missing B view")?;
    assert!(b_before_topo.seq >= 2);
    proxy_state.borrow_mut().delay_topo_shard = Some((0, Duration::from_millis(600)));
    let drained_a = send_drain(&ctrl, 0, ep_a)
      .await?
      .recv()
      .await
      .map_err(|_| "topo-delayed drain reply lost")?
      .map_err(|err| format!("topo-delayed drain failed: {err}"))?;
    assert_eq!(drained_a, ep_a);
    assert_eq!(proxy_state.borrow().revoke_cnt, 1);
    assert_eq!(proxy_state.borrow().watched_expired_cnt, 0);
    let b_after_topo = view_lease(&w_rpc, 1).await?.ok_or("missing B after topo")?;
    assert_eq!((b_after_topo.owner, b_after_topo.epoch), (Some(2), ep_b));
    assert!(b_after_topo.seq >= b_before_topo.seq);

    // Re-acquire A, wait past the earlier TTL, then block ONLY A's M_LEASE_REVOKE across 3 TTLs.
    proxy_state.borrow_mut().delay_topo_shard = None;
    let ep_a2 = acquire_shard(&ctrl, 0).await?;
    assert!(ep_a2 > ep_a);

    let b_baseline = view_lease(&w_rpc, 1).await?.ok_or("missing B baseline")?;
    let base_renew_cnt = proxy_state.borrow().watched_renew_ok_cnt;
    proxy_state.borrow_mut().delay_revoke_shard = Some((0, Duration::from_millis(1_800)));

    // Fire Drain on A, verify duplicate Drain rejects immediately, then cancel/drop the wait rx.
    let rx_a2 = send_drain(&ctrl, 0, ep_a2).await?;
    let dup_while_revoking = send_drain(&ctrl, 0, ep_a2)
      .await?
      .recv()
      .await
      .map_err(|_| "dup drain reply lost")?;
    assert!(
      dup_while_revoking.is_err(),
      "in-flight revoke must reject duplicate drain immediately"
    );
    drop(rx_a2);

    // Flood control messages across > 3 lease TTLs while A's M_LEASE_REVOKE is delayed.
    let (mut max_inflight, mut accepted_ok, mut dropped) = (0_usize, 0_u64, 0_u64);
    let mut last_seq = b_baseline.seq;
    let t0 = Instant::now();
    loop {
      let mut pending = Vec::new();
      for _ in 0..2 {
        for probe in FLOOD_PROBE_LI {
          pending.push((probe, send_probe(&ctrl, probe, ep_a2, ep_b).await?));
        }
      }
      max_inflight = max_inflight.max(pending.len());
      for (probe, rx) in pending {
        let Ok(reply) = rx.recv().await else {
          dropped += 1;
          continue;
        };
        match (probe, reply) {
          (FloodProbe::DupDrain | FloodProbe::StaleDrain, Err(_)) => {}
          (FloodProbe::Acquire | FloodProbe::OnDemand, Ok(ep)) if ep == ep_b => accepted_ok += 1,
          (probe, other) => return Err(format!("unexpected probe {probe:?} -> {other:?}").into()),
        }
      }
      let view = view_lease(&w_rpc, 1).await?.ok_or("B must stay leased")?;
      assert_eq!((view.owner, view.epoch), (Some(2), ep_b));
      assert!(view.seq >= last_seq, "B seq regressed from {last_seq}");
      last_seq = view.seq;
      if t0.elapsed() >= FLOOD_SPAN && proxy_state.borrow().revoke_done_cnt >= 2 {
        break;
      }
      if t0.elapsed() >= Duration::from_secs(30) {
        let st = proxy_state.borrow();
        return Err(
          format!(
            "delayed revoke must finish within test budget (revoke_cnt={}, revoke_done_cnt={})",
            st.revoke_cnt, st.revoke_done_cnt
          )
          .into(),
        );
      }
      sleep(Duration::from_millis(35)).await;
    }

    let b_end = view_lease(&w_rpc, 1).await?.ok_or("B must remain leased")?;
    assert_eq!((b_end.owner, b_end.epoch), (Some(2), ep_b));
    assert!(b_end.seq >= b_baseline.seq + 6, "b_end={b_end:?}");
    assert_eq!(dropped, 0);
    assert!(accepted_ok > 0 && max_inflight <= 16);
    assert_eq!(proxy_state.borrow().watched_expired_cnt, 0);
    assert!(proxy_state.borrow().watched_renew_ok_cnt >= base_renew_cnt + 6);

    // After A's cancelled drain completes, replaying old epoch drains must fail, and re-acquire advances epoch.
    proxy_state.borrow_mut().delay_revoke_shard = None;
    let old_ep_retry = send_drain(&ctrl, 0, ep_a2)
      .await?
      .recv()
      .await
      .map_err(|_| "stale retry reply lost")?;
    assert!(old_ep_retry.is_err());

    let ep_a3 = acquire_shard(&ctrl, 0).await?;
    assert!(ep_a3 > ep_a2);
    let stale_after_reacq = send_drain(&ctrl, 0, ep_a2)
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
fn if275_fenced_renew_terminates_lease_and_cleans_owner() -> TestResult {
  let dw = unique_dir("if275-renew-witness")?;
  let dd = unique_dir("if275-renew-data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      handles,
      ..
    } = boot_proxy_env(&stop, &dw, &dd, Some(1_000), 71).await?;

    let ctrl = md.shard_ctrl_tx();
    let ep_0 = acquire_shard(&ctrl, 0).await?;
    assert_eq!(md.lookup_shard_owner(0).await, Some(0));

    // Inject DriverErr::Fenced on the next renewal for shard 0.
    proxy_state.borrow_mut().inject_fenced_renew_shard = Some(0);
    timeout(Duration::from_secs(4), async {
      while proxy_state.borrow().fenced_renew_cnt == 0 || md.lookup_shard_owner(0).await.is_some() {
        sleep(Duration::from_millis(10)).await;
      }
    })
    .await
    .map_err(|_| "DriverErr::Fenced renewal must retire grant and clear shard owner")?;

    // Wait past TTL to ensure renew stops retrying fenced ep_0 and witness lease expires cleanly.
    sleep(Duration::from_millis(1_200)).await;
    assert_eq!(proxy_state.borrow().fenced_renew_cnt, 1);
    assert_eq!(md.lookup_shard_owner(0).await, None);

    proxy_state.borrow_mut().inject_fenced_renew_shard = None;
    let ep_1 = acquire_shard(&ctrl, 0).await?;
    assert!(ep_1 > ep_0);
    assert_eq!(md.lookup_shard_owner(0).await, Some(0));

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
fn if275_fenced_drain_terminates_held_grant_cleanly() -> TestResult {
  let dw = unique_dir("if275-drain-witness")?;
  let dd = unique_dir("if275-drain-data")?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let ProxyEnv {
      md,
      proxy_state,
      handles,
      ..
    } = boot_proxy_env(&stop, &dw, &dd, Some(1_000), 81).await?;

    let ctrl = md.shard_ctrl_tx();
    let ep_0 = acquire_shard(&ctrl, 0).await?;
    assert_eq!(md.lookup_shard_owner(0).await, Some(0));

    proxy_state.borrow_mut().inject_fenced_revoke_shard = Some(0);
    let drain_res = send_drain(&ctrl, 0, ep_0)
      .await?
      .recv()
      .await
      .map_err(|_| "fenced drain reply lost")?
      .map_err(|err| format!("DriverErr::Fenced drain must complete terminal cleanup: {err}"))?;
    assert_eq!(drain_res, ep_0);
    assert_eq!(proxy_state.borrow().fenced_revoke_cnt, 1);
    assert_eq!(md.lookup_shard_owner(0).await, None);

    // Repeating drain on the retired epoch must be rejected.
    let repeat_res = send_drain(&ctrl, 0, ep_0)
      .await?
      .recv()
      .await
      .map_err(|_| "repeat drain reply lost")?;
    assert!(repeat_res.is_err());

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
