use core::time::Duration;
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::DeadlineMs;
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::NodeShardCtrlCmd,
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{Either, current_net_core, rt::run_each_unpinned_with, select, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;

use crate::common::{base_cfg, free_peer_block, peer_offset, unique_dir, view_lease};

#[test]
fn if148_if88_multicore_lock_release_fast_lane_and_local_fast_path() {
  let dir = unique_dir("148_mc");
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
        if let Some(wh) =
          boot_node_witness_with_relay_and_cluster_identity(&c, roles, WitnessBootOpts { node_id: 1, core_idx: ctx.core_idx, relay: Some(m.witness().clone()), cluster_identity: None }, &stop)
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
        let kv = kv_opt.expect("kv backend");

        if ctx.core_idx == 0 {
          let k0 = (0..1024_u32)
            .map(|i| format!("mc-s0-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 0).unwrap_or(false))
            .expect("shard 0 key");
          let k1 = (0..1024_u32)
            .map(|i| format!("mc-s1-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 key");
          let k1_sat = (0..1024_u32)
            .map(|i| format!("mc-s1-sat-{i}").into_bytes())
            .find(|k| *k != k1 && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 saturate key");
          let k1_other = (0..1024_u32)
            .map(|i| format!("mc-s1-other-{i}").into_bytes())
            .find(|k| {
              *k != k1 && *k != k1_sat && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false)
            })
            .expect("shard 1 general key");
          let (f0, f1) = (
            [kv.shard_fence(&k0).expect("f0")],
            [kv.shard_fence(&k1).expect("f1")],
          );

          // IF88: warm remote-core cache once, then assert 0 cross-core mesh lookups over 25 local & remote rounds.
          let _ = kv.get(&k0, None, None).await.map_err(|e| format!("{e:?}"))?;
          let _ = kv.get(&k1, None, None).await.map_err(|e| format!("{e:?}"))?;
          let lookup_before = m.mesh_lookup_cnt().await;
          for round in 0..25_u32 {
            let (v0, v1) = (
              format!("l-{round}").into_bytes(),
              format!("r-{round}").into_bytes(),
            );
            kv.write_batch(
              &f0,
              &[WriteItem {
                key: k0.clone(),
                op: WriteOp::Put(v0.clone()),
                cond: WriteCond::None,
              }],
              None,
            )
            .await
            .map_err(|e| format!("{e:?}"))?;
            kv.write_batch(
              &f1,
              &[WriteItem {
                key: k1.clone(),
                op: WriteOp::Put(v1.clone()),
                cond: WriteCond::None,
              }],
              None,
            )
            .await
            .map_err(|e| format!("{e:?}"))?;
            assert_eq!(
              kv.get(&k0, None, None).await.map_err(|e| format!("{e:?}"))?,
              Some(v0)
            );
            assert_eq!(
              kv.get(&k1, None, None).await.map_err(|e| format!("{e:?}"))?,
              Some(v1)
            );
          }
          assert_eq!(
            m.mesh_lookup_cnt().await,
            lookup_before,
            "IF88: local & warmed hits must incur 0 cross-core mesh lookups"
          );

          // IF148: txn A locks `k1` and txn B blocks on `k1`; then 48 `deadline = None` waiters saturate `k1_sat`.
          // Unrelated finite-deadline `TxnLock`, general KV ops, and `txn_a.unlock_keys` fast lane must stay unblocked.
          let mut txn_a = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_a
            .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("txn_a lock failed: {e:?}"))?;
          let mut txn_sat = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_sat
            .lock_keys(&[&k1_sat], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("txn_sat lock failed: {e:?}"))?;

          let (got_b_tx, got_b_rx) = mpmc::one_async::<bool>();
          let (kv_b, key_b) = (kv.clone(), k1.clone());
          let mut waiter_handles = vec![spawn_local(async move {
            if let Ok(mut tx) = kv_b.begin(None).await {
              let res = tx
                .lock_keys(&[&key_b], LockMode::Exclusive, LockWaitPolicy::Block, None)
                .await;
              let _ = got_b_tx.try_send(res.is_ok());
              let _ = tx.rollback().await;
            }
          })];
          sleep(Duration::from_millis(20)).await;
          for _ in 0..48_usize {
            let (kv_w, key_w) = (kv.clone(), k1_sat.clone());
            waiter_handles.push(spawn_local(async move {
              if let Ok(mut tx) = kv_w.begin(None).await {
                let _ = tx
                  .lock_keys(&[&key_w], LockMode::Exclusive, LockWaitPolicy::Block, None)
                  .await;
                let _ = tx.rollback().await;
              }
            }));
          }
          sleep(Duration::from_millis(80)).await;

          // Unrelated key finite-deadline TxnLock must succeed within <= 500ms despite 48 blocked `deadline = None` waiters.
          let dl_ms = hio_exec::try_now_ms()
            .expect("mono clock")
            .saturating_add(500);
          let mut txn_unrel = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          let t_lock = Instant::now();
          let lock_unrel = select(
            sleep(Duration::from_millis(500)),
            txn_unrel.lock_keys(
              &[&k1_other],
              LockMode::Exclusive,
              LockWaitPolicy::Block,
              Some(DeadlineMs::new(dl_ms)),
            ),
          )
          .await;
          assert!(
            matches!(lock_unrel, Either::Right(Ok(())))
              && t_lock.elapsed() < Duration::from_millis(500),
            "IF148: unrelated finite-deadline TxnLock stalled under 48 waiters: {:?}",
            t_lock.elapsed()
          );
          txn_unrel
            .unlock_keys(&[&k1_other])
            .await
            .map_err(|e| format!("unlock unrel failed: {e:?}"))?;
          txn_unrel.rollback().await.map_err(|e| format!("{e:?}"))?;

          // General lane on core 1 must still execute with saturated lock mailbox.
          kv.write_batch(
            &f1,
            &[WriteItem {
              key: k1_other.clone(),
              op: WriteOp::Put(b"unblocked".to_vec()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await
          .map_err(|e| format!("general write during lock saturation failed: {e:?}"))?;
          assert_eq!(
            kv.get(&k1_other, None, None)
              .await
              .map_err(|e| format!("{e:?}"))?,
            Some(b"unblocked".to_vec())
          );

          // Release lane on core 1 must deliver `txn_a.unlock_keys` and unblock `txn_b` promptly.
          txn_a
            .unlock_keys(&[&k1])
            .await
            .map_err(|e| format!("txn_a unlock failed: {e:?}"))?;
          txn_a
            .rollback()
            .await
            .map_err(|e| format!("txn_a rollback failed: {e:?}"))?;
          let unblocked = matches!(
            select(sleep(Duration::from_secs(3)), got_b_rx.recv()).await,
            Either::Right(Ok(true))
          );
          assert!(
            unblocked,
            "IF148: release fast lane must unblock queued lock waiter despite saturated lock concurrency"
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

#[test]
fn if145_concurrent_acquire_coalesces_same_shard_and_runs_multi_shard_in_parallel() {
  let dir = unique_dir("145_coal");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.init_shard_li = Some(Vec::new());
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let witness_addr = peer_offset(peer_base, 2);

  let mesh = KvNodeMesh::new(2, 8);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg.clone();
      let mesh = mesh.clone();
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
        let core_idx = ctx.core_idx;
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, core_idx, &stop)
          .await
          .expect("obj");
        if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
          &cfg,
          roles,
          WitnessBootOpts {
            node_id: 1,
            core_idx,
            relay: Some(mesh.witness().clone()),
            cluster_identity: None,
          },
          &stop,
        )
        .await
        .expect("witness")
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &cfg,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx,
            obj: obj_opt,
            mesh: Some(mesh.clone()),
          },
          &stop,
        )
        .await
        .expect("kv");
        hs.extend(khs);
        let _kv = kv_opt.expect("kv");

        if core_idx == 0 {
          let shard_ctrl = mesh.shard_ctrl_tx();
          let mut s0_handles = Vec::new();
          for _ in 0..6 {
            let tx = shard_ctrl.clone();
            s0_handles.push(spawn_local(async move {
              let (rtx, rrx) = mpmc::one_async();
              tx.send(NodeShardCtrlCmd::Acquire {
                shard_id: 0,
                reply: rtx,
              })
              .await
              .expect("send s0");
              rrx.recv().await.expect("recv s0").expect("s0 ok")
            }));
          }
          let mut multi_handles = Vec::new();
          for sid in [2_u64, 4, 6] {
            let tx = shard_ctrl.clone();
            multi_handles.push(spawn_local(async move {
              let (rtx, rrx) = mpmc::one_async();
              tx.send(NodeShardCtrlCmd::Acquire {
                shard_id: sid,
                reply: rtx,
              })
              .await
              .expect("send multi");
              (
                sid,
                rrx.recv().await.expect("recv multi").expect("multi ok"),
              )
            }));
          }

          let mut s0_epochs = Vec::new();
          for h in s0_handles {
            s0_epochs.push(h.await.expect("join s0"));
          }
          let ep0 = s0_epochs[0];
          assert!(ep0 >= 1, "shard 0 must acquire valid epoch");
          assert!(
            s0_epochs.iter().all(|&ep| ep == ep0),
            "coalesced callers must observe identical epoch: {s0_epochs:?}"
          );
          for h in multi_handles {
            let (sid, ep) = h.await.expect("join multi");
            assert!(ep >= 1, "concurrent even shard {sid} must acquire cleanly");
          }

          let ep = PlainEndpoint::bind(
            current_net_core(),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            PlainCfg::new(DcidRoute::new(0, 14)),
          )
          .expect("ep");
          let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
          let v0 = view_lease(&rpc, 0).await.expect("view s0");
          assert_eq!(
            v0.epoch, ep0,
            "single coalesced acquire must issue one epoch on witness"
          );
          assert_eq!(
            v0.seq, 1,
            "coalesced 6-caller Acquire must not re-run publish: seq={}",
            v0.seq
          );

          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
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
