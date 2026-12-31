//! Takeover auto-recovery, inter-page drain cancellation, and same-shard re-entry checks for `IF110`.

use core::{cell::Cell, time::Duration};
use std::{fs, rc::Rc};

use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_tenant::{EngineHub, TenantErr};
use anydb_spi_type::EngineMask;
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{bootstrap::await_listener_li, node_topo::NodeShardCtrlCmd},
};
use anydb_tenant::{Error, RESOURCE_RECOVERY_PAGE_LIMIT, TenantPlane};
use hio::{Runtime, time::sleep};
use hio_chan::mpmc;
use hio_sync::AbortSource;

use super::{
  super::{
    super::shared::{base_cfg, free_peer_block, unique_dir},
    support::{
      BoxedKv, boot_kv_node, box_fut, drain_shard_1, find_shard1_tenant, read_resource_quota,
      resource_probe_key, seed_three_plus_pages_mixed, try_read_resource_quota,
    },
  },
  InterPageAbortPgAdapter, active_ids_of,
};

#[test]
fn if110_takeover_auto_recovery_settles_pages_and_reentry_keeps_zero_delta() {
  let dir = unique_dir("takeover-auto");
  let peer1 = free_peer_block();
  let mut cfg1 = base_cfg(&dir);
  cfg1.engine.shared.node_id = Some(1);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg1.node.cluster_id = Some(1);
  cfg1.node.peer_listen = Some(peer1);
  cfg1.node.shard_count = Some(2);
  cfg1.node.init_shard_li = Some(vec![0, 1]);
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");

  Runtime::new().expect("rt").block_on(box_fut(async move {
    let (stop1, mesh1, kv1, obj1, handle_li1) = box_fut(boot_kv_node(&cfg1, roles1)).await;
    let plane = TenantPlane::new(BoxedKv::new(kv1.clone())).expect("plane");
    box_fut(plane.bootstrap_root(EngineMask::ALL))
      .await
      .expect("bootstrap root");
    let tid = box_fut(find_shard1_tenant(&plane, &kv1, "t-if110-auto")).await;

    let seeded = box_fut(seed_three_plus_pages_mixed(&plane, tid)).await;
    let total_seeded = seeded.active_cnt + seeded.interrupted_s3_cnt + seeded.interrupted_pg_cnt;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      total_seeded as u64
    );
    let expected_active_ids = box_fut(active_ids_of(&plane, tid)).await;
    assert_eq!(expected_active_ids.len(), seeded.active_cnt);

    // Revoking the old grant must stop every further claim for the shard.
    box_fut(drain_shard_1(&kv1, &mesh1)).await;
    assert_eq!(box_fut(mesh1.lookup_shard_owner(1)).await, None);
    sleep(Duration::from_millis(30)).await;
    // A revoked shard fences every routed read and write, so no recovery claim
    // can advance while the grant is unheld.
    assert!(
      matches!(
        box_fut(try_read_resource_quota(&kv1, tid)).await,
        Err(KvErr::StaleEpoch { .. })
      ),
      "revoked shard must reject quota reads"
    );
    assert!(
      matches!(
        box_fut(plane.pending_retire_resources_of(tid)).await,
        Err(Error::Kv(KvErr::StaleEpoch { .. }))
      ),
      "revoked shard must reject pending resource reads"
    );

    // Takeover drives the shard holder's own recovery without any manual recovery call.
    let (tx, rx) = mpmc::one_async();
    mesh1
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 1,
        reply: tx,
      })
      .await
      .expect("send takeover");
    let _ = rx
      .recv()
      .await
      .expect("recv takeover")
      .expect("takeover ok");

    let mut converged = false;
    for _ in 0..240 {
      if let Ok(pending) = box_fut(plane.pending_retire_resources_of(tid)).await
        && pending.len() == seeded.active_cnt
      {
        converged = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      converged,
      "takeover recovery must settle every interrupted resource across pages"
    );
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );
    assert_eq!(
      box_fut(active_ids_of(&plane, tid)).await,
      expected_active_ids,
      "takeover recovery must preserve every active resource"
    );

    // Repeated live re-entry and repeated takeover must return zero extra quota.
    for _ in 0..2 {
      let (tx_re, rx_re) = mpmc::one_async();
      mesh1
        .shard_ctrl_tx()
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: 1,
          reply: tx_re,
        })
        .await
        .expect("send reentry");
      let _ = rx_re
        .recv()
        .await
        .expect("recv reentry")
        .expect("reentry ok");
    }
    sleep(Duration::from_millis(50)).await;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );

    box_fut(drain_shard_1(&kv1, &mesh1)).await;
    let (tx_take, rx_take) = mpmc::one_async();
    mesh1
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 1,
        reply: tx_take,
      })
      .await
      .expect("send repeat takeover");
    let _ = rx_take
      .recv()
      .await
      .expect("recv repeat takeover")
      .expect("repeat takeover ok");
    sleep(Duration::from_millis(80)).await;
    // Async topo sync may still be propagating the new snapshot; wait until shard 1 is routable.
    let probe_key = resource_probe_key(tid);
    for _ in 0..80 {
      if kv1.shard_fence(&probe_key).is_ok() {
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );
    assert_eq!(
      box_fut(active_ids_of(&plane, tid)).await,
      expected_active_ids,
      "repeat takeover must preserve every active resource"
    );

    drop(plane);
    stop1.trigger();
    box_fut(await_listener_li(&stop1, handle_li1))
      .await
      .expect("stop node1");
    drop((mesh1, kv1, obj1));
  }));

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if110_interpage_drain_abort_and_same_shard_reentry_zero_delta() {
  let dir = unique_dir("interpage-reentry");
  let peer1 = free_peer_block();
  let mut cfg1 = base_cfg(&dir);
  cfg1.engine.shared.node_id = Some(1);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg1.node.cluster_id = Some(1);
  cfg1.node.peer_listen = Some(peer1);
  cfg1.node.shard_count = Some(2);
  cfg1.node.init_shard_li = Some(vec![0, 1]);
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");

  Runtime::new().expect("rt").block_on(box_fut(async move {
    let (stop1, mesh1, kv1, obj1, handle_li1) = box_fut(boot_kv_node(&cfg1, roles1)).await;
    let boxed = BoxedKv::new(kv1.clone());
    let stats = Rc::clone(&boxed.stats);
    let plane = TenantPlane::new(boxed).expect("plane");
    box_fut(plane.bootstrap_root(EngineMask::ALL))
      .await
      .expect("bootstrap root");
    let tid = box_fut(find_shard1_tenant(&plane, &kv1, "t-if110-drain")).await;

    let seeded = box_fut(seed_three_plus_pages_mixed(&plane, tid)).await;
    let total_seeded = seeded.active_cnt + seeded.interrupted_s3_cnt + seeded.interrupted_pg_cnt;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      total_seeded as u64
    );
    let expected_active_ids = box_fut(active_ids_of(&plane, tid)).await;
    assert_eq!(expected_active_ids.len(), seeded.active_cnt);

    // Abort mid-sweep after 2 PG claims on page 1; zero further items may be claimed afterwards.
    let abort_src = Rc::new(AbortSource::new());
    let retire_calls = Rc::new(Cell::new(0_usize));
    let abort_hub = EngineHub::new(InterPageAbortPgAdapter {
      retire_calls: Rc::clone(&retire_calls),
      abort_after_calls: 2,
      abort_src: Rc::clone(&abort_src),
    });
    let tok = abort_src.token();
    stats.reset();
    let abort_err = box_fut(plane.recover_resources_with_abort(&abort_hub, tid, &tok))
      .await
      .expect_err("inter-page abort must cancel recovery");
    assert!(matches!(abort_err, Error::Spi(TenantErr::Cancelled)));
    assert_eq!(retire_calls.get(), 2, "0 new claims after abort trigger");
    assert!(stats.max_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT);

    // Revoke shard 1 lease cleanly and verify 0 new claims occur while revoked.
    let quota_before_drain = box_fut(read_resource_quota(&kv1, tid)).await;
    assert_eq!(quota_before_drain, (total_seeded - 2) as u64);
    box_fut(drain_shard_1(&kv1, &mesh1)).await;
    assert_eq!(box_fut(mesh1.lookup_shard_owner(1)).await, None);
    sleep(Duration::from_millis(30)).await;
    // A revoked shard fences every routed read and write, so no recovery claim
    // can advance while the grant is unheld.
    assert!(
      matches!(
        box_fut(try_read_resource_quota(&kv1, tid)).await,
        Err(KvErr::StaleEpoch { .. })
      ),
      "revoked shard must reject quota reads"
    );

    // Same-shard re-acquisition automatically finishes remaining >3-page interrupted resources.
    let (tx, rx) = mpmc::one_async();
    mesh1
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 1,
        reply: tx,
      })
      .await
      .expect("send acq shard 1");
    let _ = rx.recv().await.expect("recv acq").expect("acquire ok");

    let mut converged = false;
    for _ in 0..160 {
      if let Ok(pending) = box_fut(plane.pending_retire_resources_of(tid)).await
        && pending.len() == seeded.active_cnt
      {
        converged = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      converged,
      "re-acquiring shard 1 must finish remaining pages"
    );
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );
    assert_eq!(
      box_fut(active_ids_of(&plane, tid)).await,
      expected_active_ids,
      "re-acquisition must preserve every active resource"
    );

    // Same-shard live re-entry and repeated drain+acquire produce 0 incremental quota changes.
    for _ in 0..2 {
      let (tx_re, rx_re) = mpmc::one_async();
      mesh1
        .shard_ctrl_tx()
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: 1,
          reply: tx_re,
        })
        .await
        .expect("send live re-acq");
      let _ = rx_re
        .recv()
        .await
        .expect("recv live re-acq")
        .expect("re-acq ok");
    }
    sleep(Duration::from_millis(50)).await;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );

    box_fut(drain_shard_1(&kv1, &mesh1)).await;
    let (tx_take, rx_take) = mpmc::one_async();
    mesh1
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 1,
        reply: tx_take,
      })
      .await
      .expect("send repeat takeover");
    let _ = rx_take
      .recv()
      .await
      .expect("recv repeat takeover")
      .expect("repeat takeover ok");
    sleep(Duration::from_millis(50)).await;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );
    assert_eq!(
      box_fut(active_ids_of(&plane, tid)).await,
      expected_active_ids,
      "repeat takeover must preserve every active resource"
    );

    drop(plane);
    stop1.trigger();
    box_fut(await_listener_li(&stop1, handle_li1))
      .await
      .expect("stop node1");
    drop((mesh1, kv1, obj1));
  }));

  let _ = fs::remove_dir_all(&dir);
}
