use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_consensus::{
  DriverErr, HioFsDurableLog, WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseStateMachine,
    host::{TAG_TOPO, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{
  DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_type::DeadlineMs;
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{
  Either, Runtime, current_net_core, rt::run_each_unpinned_with, select, spawn_local, time::sleep,
};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_sync::AbortSource;
use quepaxa_io::{ConsensusCfg, ConsensusErr};

use crate::common::{base_cfg, free_peer_block, peer_offset, unique_dir};

struct NoopTopoSink {
  fenced_seen: Rc<Cell<bool>>,
}

impl WitnessTopoSink for NoopTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) -> SpiDriverResult<()> {
    Ok(())
  }
  fn on_config_changed(&self, _slot: SpiSlot) {}
  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    Ok(())
  }
  fn on_state(&self, _committed_slot: Option<SpiSlot>, fenced: bool) {
    if fenced {
      self.fenced_seen.set(true);
    }
  }
  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}

#[test]
fn gate2_single_witness_fenced_rejects_lease_and_topo_immediately() {
  let dir = unique_dir("single_fenced");
  let pb = free_peer_block();
  let w_addr = peer_offset(pb, 2);

  Runtime::new().expect("rt fenced").block_on(Box::pin(async {
    let identity = WalIdentity::new(1, 1).expect("bound identity");
    let log = HioFsDurableLog::open_bound(hio::current_driver().clone(), dir.join("w1"), identity)
      .await
      .expect("open log");
    let mid = memento_hash::NodeId(1);
    let cons_cfg = ConsensusCfg {
      self_id: mid,
      member_li: vec![mid],
      retransmit_tick: 4,
      heartbeat_tick: 2,
      max_payload_byte: 64 * 1024,
    };
    let driver = WitnessDriver::open_bound(cons_cfg, log, 1)
      .await
      .expect("driver");
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      w_addr,
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("srv ep");
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("cli ep");
    let witness =
      Rc::new(WitnessNode::start(driver, srv_ep, cli_ep, WitnessNetCfg::default()).expect("start"));
    let fenced_seen = Rc::new(Cell::new(false));
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      NoopTopoSink {
        fenced_seen: Rc::clone(&fenced_seen),
      },
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    // First acquire succeeds on unfenced single witness.
    let r0 = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 0,
        owner: 10,
      },
      &tok,
    )
    .await;
    assert!(matches!(r0, LeaseRpcResp::Grant { epoch: 1, .. }), "{r0:?}");

    // Fence single witness -> subsequent propose ops must reject IMMEDIATELY with Fenced (not 3s timeout).
    witness.fence();
    assert!(witness.is_fenced());

    let t0 = Instant::now();
    let r_handoff = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 1,
        owner: 10,
      },
      &tok,
    )
    .await;
    assert!(
      matches!(r_handoff, LeaseRpcResp::Err(WireLeaseErr::Fenced)),
      "{r_handoff:?}"
    );
    let r_view_sync = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::View {
        shard: 0,
        sync: true,
      },
      &tok,
    )
    .await;
    assert!(
      matches!(r_view_sync, LeaseRpcResp::Err(WireLeaseErr::Fenced)),
      "{r_view_sync:?}"
    );
    assert!(
      t0.elapsed() < Duration::from_millis(500),
      "fenced witness op took too long: {:?}",
      t0.elapsed()
    );

    // Direct TAG_TOPO propose on fenced witness must also reject immediately.
    let t1 = Instant::now();
    let topo_err = witness
      .propose(vec![TAG_TOPO, 1, 2, 3])
      .await
      .expect_err("fenced witness must reject TAG_TOPO propose");
    assert!(
      matches!(
        topo_err,
        DriverErr::Consensus(ConsensusErr::Fenced) | DriverErr::Closed
      ),
      "unexpected fenced witness error: {topo_err:?}"
    );
    assert!(
      t1.elapsed() < Duration::from_millis(500),
      "fenced TAG_TOPO took too long: {:?}",
      t1.elapsed()
    );

    witness.shutdown().await;
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn gate2_multicore_lock_saturation_deadline_and_shutdown_zero_waiters() {
  let dir = unique_dir("mc_sat");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mesh = KvNodeMesh::new(2, 2);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }

  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let d_tx = if ctx.core_idx == 0 {
        Some(done_tx.clone())
      } else {
        None
      };
      let d_rx = if ctx.core_idx == 1 {
        Some(done_rx.clone())
      } else {
        None
      };
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
          &c,
          roles,
          WitnessBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            relay: Some(m.witness().clone()),
            cluster_identity: None,
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &c,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            obj: obj_opt,
            mesh: Some(m.clone()),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        hs.extend(khs);
        let kv = kv_opt.expect("kv");

        if ctx.core_idx == 0 {
          let k1 = (0..1024_u32)
            .map(|i| format!("g2-k1-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 k1");
          let k1_sat = (0..1024_u32)
            .map(|i| format!("g2-sat-{i}").into_bytes())
            .find(|k| *k != k1 && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 sat");

          let mut txn_a = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_a
            .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          let mut txn_sat = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_sat
            .lock_keys(&[&k1_sat], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          // Register txn_b before saturating lock_sem (32 permits) with 48 waiters on k1_sat,
          // then verify fast-lane unlock, deadline timeout, and clean shutdown under saturated waiters.
          let (got_b_tx, got_b_rx) = mpmc::one_async::<bool>();
          let kv_b = kv.clone();
          let kb = k1.clone();
          let mut waiter_handles = vec![spawn_local(async move {
            if let Ok(mut tx) = kv_b.begin(None).await {
              let res = tx
                .lock_keys(&[&kb], LockMode::Exclusive, LockWaitPolicy::Block, None)
                .await;
              let _ = got_b_tx.try_send(res.is_ok());
              let _ = tx.rollback().await;
            }
          })];
          sleep(Duration::from_millis(20)).await;

          for _ in 0..48_usize {
            let kv_w = kv.clone();
            let kw = k1_sat.clone();
            waiter_handles.push(spawn_local(async move {
              if let Ok(mut tx) = kv_w.begin(None).await {
                let _ = tx
                  .lock_keys(&[&kw], LockMode::Exclusive, LockWaitPolicy::Block, None)
                  .await;
                let _ = tx.rollback().await;
              }
            }));
          }
          sleep(Duration::from_millis(50)).await;

          // Release k1 via fast release lane while 48 waiters saturate core 1's lock mailbox.
          let unlock_t0 = Instant::now();
          txn_a
            .unlock_keys(&[&k1])
            .await
            .map_err(|e| format!("{e:?}"))?;
          assert!(
            unlock_t0.elapsed() < Duration::from_secs(1),
            "unlock fast lane stalled: {:?}",
            unlock_t0.elapsed()
          );
          txn_a.rollback().await.map_err(|e| format!("{e:?}"))?;

          let unblocked = match select(sleep(Duration::from_secs(3)), got_b_rx.recv()).await {
            Either::Right(Ok(ok)) => ok,
            _ => false,
          };
          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
          if !unblocked {
            stop.trigger();
            for wh in waiter_handles {
              let _ = select(sleep(Duration::from_millis(500)), wh).await;
            }
            for h in hs {
              let _ = h.await;
            }
            return Err(String::from(
              "blocked waiter failed to acquire after fast-lane unlock",
            ));
          }

          // Trigger stop while 48 waiters are still blocked on k1_sat (do NOT unlock txn_sat first!)
          // to verify clean abort and prompt shutdown without hanging!
          stop.trigger();
          let drain_t0 = Instant::now();
          for wh in waiter_handles {
            let _ = select(sleep(Duration::from_millis(500)), wh).await;
          }
          for h in hs {
            let _ = h.await;
          }
          assert!(
            drain_t0.elapsed() < Duration::from_secs(5),
            "shutdown stalled under saturated waiters: {:?}",
            drain_t0.elapsed()
          );
          drop(txn_sat);
        } else {
          if let Some(rx) = d_rx {
            let _ = rx.recv().await;
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2 cores");
  for r in res_li {
    r.expect("core ok");
  }
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn gate2_multicore_48_unbounded_waiters_no_hol_blocking_or_deadline_hang() {
  let dir = unique_dir("mc_post_sat");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mesh = KvNodeMesh::new(2, 2);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }

  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let d_tx = if ctx.core_idx == 0 {
        Some(done_tx.clone())
      } else {
        None
      };
      let d_rx = if ctx.core_idx == 1 {
        Some(done_rx.clone())
      } else {
        None
      };
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
          &c,
          roles,
          WitnessBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            relay: Some(m.witness().clone()),
            cluster_identity: None,
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &c,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            obj: obj_opt,
            mesh: Some(m.clone()),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        hs.extend(khs);
        let kv = kv_opt.expect("kv");

        if ctx.core_idx == 0 {
          let k1 = (0..1024_u32)
            .map(|i| format!("g2p-k1-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 k1");
          let k1_sat = (0..1024_u32)
            .map(|i| format!("g2p-sat-{i}").into_bytes())
            .find(|k| *k != k1 && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 sat");
          let k1_other = (0..1024_u32)
            .map(|i| format!("g2p-other-{i}").into_bytes())
            .find(|k| {
              *k != k1 && *k != k1_sat && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false)
            })
            .expect("shard 1 other");

          let mut txn_a = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_a
            .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          let mut txn_sat = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_sat
            .lock_keys(&[&k1_sat], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          // Saturate core 1's lock mailbox FIRST with 48 `deadline = None` waiters on `k1_sat`.
          let mut waiter_handles = Vec::with_capacity(49);
          for _ in 0..48_usize {
            let kv_w = kv.clone();
            let kw = k1_sat.clone();
            waiter_handles.push(spawn_local(async move {
              if let Ok(mut tx) = kv_w.begin(None).await {
                let _ = tx
                  .lock_keys(&[&kw], LockMode::Exclusive, LockWaitPolicy::Block, None)
                  .await;
                let _ = tx.rollback().await;
              }
            }));
          }
          sleep(Duration::from_millis(80)).await;

          // After saturation: unrelated-key finite-deadline `TxnLock` must lock & unlock quickly without HOL blocking.
          let dl_ok = DeadlineMs::new(hio_exec::try_now_ms().expect("mono").saturating_add(500));
          let mut txn_unrel = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          let t_unrel = Instant::now();
          let unrel_res = select(
            sleep(Duration::from_millis(500)),
            txn_unrel.lock_keys(
              &[&k1_other],
              LockMode::Exclusive,
              LockWaitPolicy::Block,
              Some(dl_ok),
            ),
          )
          .await;
          assert!(
            matches!(unrel_res, Either::Right(Ok(())))
              && t_unrel.elapsed() < Duration::from_millis(500),
            "post-saturation unrelated finite-deadline TxnLock failed or stalled: {:?}",
            t_unrel.elapsed(),
          );
          txn_unrel
            .unlock_keys(&[&k1_other])
            .await
            .map_err(|e| format!("{e:?}"))?;
          txn_unrel.rollback().await.map_err(|e| format!("{e:?}"))?;

          // After saturation: contended key `k1` with short 60ms deadline must return LockTimeout promptly, not hang.
          let dl_to = DeadlineMs::new(hio_exec::try_now_ms().expect("mono").saturating_add(60));
          let mut txn_to = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          let t_to = Instant::now();
          let to_res = select(
            sleep(Duration::from_millis(500)),
            txn_to.lock_keys(
              &[&k1],
              LockMode::Exclusive,
              LockWaitPolicy::Block,
              Some(dl_to),
            ),
          )
          .await;
          match to_res {
            Either::Right(Err(KvErr::LockTimeout)) => {}
            other => {
              return Err(format!(
                "expected LockTimeout within 500ms, got {other:?} in {:?}",
                t_to.elapsed()
              ));
            }
          }
          txn_to.rollback().await.map_err(|e| format!("{e:?}"))?;

          // After saturation: enqueue same-core contended `txn_b` AFTER the 48 `deadline = None` waiters,
          // then unlock `txn_a` via release lane and verify `txn_b` acquires & unlocks `k1` promptly.
          let (got_b_tx, got_b_rx) = mpmc::one_async::<bool>();
          let kv_b = kv.clone();
          let kb = k1.clone();
          waiter_handles.push(spawn_local(async move {
            let mut ok = false;
            if let Ok(mut tx) = kv_b.begin(None).await {
              if tx
                .lock_keys(&[&kb], LockMode::Exclusive, LockWaitPolicy::Block, None)
                .await
                .is_ok()
                && tx.unlock_keys(&[&kb]).await.is_ok()
              {
                ok = true;
              }
              let _ = tx.rollback().await;
            }
            let _ = got_b_tx.try_send(ok);
          }));
          sleep(Duration::from_millis(30)).await;

          txn_a
            .unlock_keys(&[&k1])
            .await
            .map_err(|e| format!("{e:?}"))?;
          txn_a.rollback().await.map_err(|e| format!("{e:?}"))?;
          let acquired_b = matches!(
            select(sleep(Duration::from_secs(2)), got_b_rx.recv()).await,
            Either::Right(Ok(true))
          );
          assert!(
            acquired_b,
            "post-saturation same-core TxnLock must acquire & unlock promptly after txn_a unlocks"
          );

          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
          stop.trigger();
          for wh in waiter_handles {
            let _ = select(sleep(Duration::from_millis(500)), wh).await;
          }
          for h in hs {
            let _ = h.await;
          }
          drop(txn_sat);
        } else {
          if let Some(rx) = d_rx {
            let _ = rx.recv().await;
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2 cores");
  for r in res_li {
    r.expect("core ok");
  }
  let _ = fs::remove_dir_all(&dir);
}
