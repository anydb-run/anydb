//! Regression tests for zero-overhead `NodeCoreKvDispatch` stop-guard wakeup (`IN-8`).

#![cfg(all(feature = "role-obj", feature = "role-kv"))]
#![recursion_limit = "256"]

use core::{cell::RefCell, time::Duration};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_rpc::{KvLocalStore, KvRpcErr};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_type::{NodeId, ShardId};
use anydb_srv::server::{
  node_kv::{CoreKvCmd, KvNodeMesh, NodeShardMgr},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{
  Runtime, current_driver, spawn_local,
  time::{sleep, timeout},
};
use hio_cache::{HybridCfg, RegionCfg};
use hio_chan::mpmc;

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-in8-stop-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

async fn make_shard_mgr(dir: &Path) -> NodeShardMgr {
  let disk = anydb_obj_disk::DiskObjStore::open(anydb_obj_disk::DiskCfg::new(dir.join("obj")))
    .await
    .expect("open disk obj");
  let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);
  let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
  region_cfg.direct = false;
  region_cfg.fixed_buf_slots = 16;
  let region = open_region_cache(current_driver(), region_cfg)
    .await
    .expect("open cache");
  let cache = HybridCache::with_cfg(
    HybridCfg::new(4 * 1024 * 1024),
    region,
    HybridAdmit::default(),
  );
  Rc::new(ShardMgr::new(NodeId::new(1), 5_000, obj_store, cache, HotCfg::default()).expect("mgr"))
}

#[test]
fn in8_01_high_concurrency_forward_chan_fast_path_roundtrip() {
  let dir = unique_dir("fast-path");
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
    let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");
    let mgr = make_shard_mgr(&dir).await;
    let dispatch0 = mesh
      .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
      .expect("dispatch");
    dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

    let rx1 = mesh.core_kv_rx(1).expect("core 1 rx");
    let worker = spawn_local(async move {
      while let Ok(cmd) = rx1.recv().await {
        if let CoreKvCmd::Get { key, reply, .. } = cmd {
          let _ = reply.try_send(Ok(Some(key)));
        }
      }
    });

    for wave in 0..8_u32 {
      let mut tasks = Vec::with_capacity(64);
      for i in 0..64_u32 {
        let d = dispatch0.clone();
        let key = format!("k-{wave}-{i}").into_bytes();
        tasks.push(spawn_local(Box::pin(async move {
          let got = d
            .get(ShardId::new(1), None, &key)
            .await
            .expect("fast-path forward must succeed");
          assert_eq!(got, Some(key));
        })));
      }
      for t in tasks {
        timeout(Duration::from_secs(2), t)
          .await
          .expect("concurrent forward roundtrip timed out")
          .expect("worker task");
      }
    }

    stop.trigger();
    let _ = topo_h.await;
    let _ = mesh_h.await;
    drop(dispatch0);
    drop(mesh);
    let _ = worker.await;
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn in8_02_full_mailbox_backpressure_wakes_immediately_on_mesh_stop() {
  let dir = unique_dir("backpressure");
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
    let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");
    let mgr = make_shard_mgr(&dir).await;
    let mut dispatch0 = mesh
      .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
      .expect("dispatch");
    dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

    // Replace core 1's mailbox with a capacity-1 channel that nobody drains so senders block on Full.
    let (tx1, _rx1_held) = mpmc::bounded_async(1);
    dispatch0.kv_tx_li[1] = tx1;

    let mut waiters = Vec::with_capacity(4);
    for idx in 0..4_u8 {
      let d = dispatch0.clone();
      waiters.push(spawn_local(async move {
        d.get(ShardId::new(1), None, &[idx]).await
      }));
    }
    sleep(Duration::from_millis(5)).await;

    stop.trigger();
    for w in waiters {
      let res = timeout(Duration::from_millis(500), w)
        .await
        .expect("backpressured sender/waiter must wake immediately on mesh stop")
        .expect("task join");
      assert_eq!(res, Err(KvRpcErr::NotHeld(ShardId::new(1))));
    }

    let _ = topo_h.await;
    let _ = mesh_h.await;
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn in8_03_pending_reply_rx_wakes_immediately_on_mesh_stop() {
  let dir = unique_dir("pending-rx");
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
    let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");
    let mgr = make_shard_mgr(&dir).await;
    let dispatch0 = mesh
      .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
      .expect("dispatch");
    dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

    let rx1 = mesh.core_kv_rx(1).expect("core 1 rx");
    let held_replies = Rc::new(RefCell::new(Vec::new()));
    let hold = Rc::clone(&held_replies);
    let drainer = spawn_local(async move {
      while let Ok(cmd) = rx1.recv().await {
        if let CoreKvCmd::Get { reply, .. } = cmd {
          hold.borrow_mut().push(reply);
        }
      }
    });

    let mut waiters = Vec::with_capacity(8);
    for idx in 0..8_u8 {
      let d = dispatch0.clone();
      waiters.push(spawn_local(async move {
        d.get(ShardId::new(1), None, &[idx]).await
      }));
    }
    let wait_dl = Instant::now() + Duration::from_secs(1);
    while held_replies.borrow().len() < 8 {
      assert!(
        Instant::now() < wait_dl,
        "timed out waiting for core 1 to park 8 replies"
      );
      sleep(Duration::from_millis(1)).await;
    }

    stop.trigger();
    for w in waiters {
      let res = timeout(Duration::from_millis(500), w)
        .await
        .expect("parked reply waiter must wake immediately on mesh stop")
        .expect("task join");
      assert_eq!(res, Err(KvRpcErr::NotHeld(ShardId::new(1))));
    }

    let _ = topo_h.await;
    let _ = mesh_h.await;
    drop(dispatch0);
    drop(mesh);
    let _ = drainer.await;
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn in8_04_destroy_and_rebuild_dispatch_has_no_aba_reuse() {
  let dir = unique_dir("aba-reuse");
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let mgr = make_shard_mgr(&dir).await;

    // 1. Sequential destroy/rebuild cycles on the same thread stress heap address reuse.
    for round in 0..24_u32 {
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(2, 4);
      let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
      let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");
      let dispatch0 = mesh
        .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
        .expect("dispatch");
      dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

      let rx1 = mesh.core_kv_rx(1).expect("core 1 rx");
      let reply_once = Rc::new(RefCell::new(None));
      let slot = Rc::clone(&reply_once);
      let drainer = spawn_local(async move {
        if let Ok(CoreKvCmd::Get { key, reply, .. }) = rx1.recv().await {
          if round % 2 == 0 {
            // Even rounds park on reply rx until mesh shutdown.
            *slot.borrow_mut() = Some(reply);
          } else {
            let _ = reply.try_send(Ok(Some(key)));
          }
        }
      });

      let key = format!("round-{round}").into_bytes();
      if round % 2 == 0 {
        let d = dispatch0.clone();
        let req = spawn_local(async move { d.get(ShardId::new(1), None, &key).await });
        sleep(Duration::from_millis(2)).await;
        stop.trigger();
        let res = timeout(Duration::from_millis(500), req)
          .await
          .expect("parked request must wake on stop")
          .expect("task join");
        assert_eq!(res, Err(KvRpcErr::NotHeld(ShardId::new(1))));
      } else {
        let got = timeout(
          Duration::from_millis(500),
          dispatch0.get(ShardId::new(1), None, &key),
        )
        .await
        .expect("fresh rebuilt dispatcher must not inherit stale stop state")
        .expect("dispatch get");
        assert_eq!(got, Some(key));
        stop.trigger();
      }

      let _ = topo_h.await;
      let _ = mesh_h.await;
      drop(dispatch0);
      drop(mesh);
      let _ = drainer.await;
    }

    // 2. Concurrent live meshes on the same thread: stopping A must not affect B.
    let (stop_a, stop_b) = (Shutdown::new(), Shutdown::new());
    let (mesh_a, mesh_b) = (KvNodeMesh::new(2, 4), KvNodeMesh::new(2, 4));
    let (ta, ma) = (
      mesh_a.topo().spawn_actor(&stop_a).expect("ta"),
      mesh_a.spawn_mesh_actor(&stop_a).expect("ma"),
    );
    let (tb, mb) = (
      mesh_b.topo().spawn_actor(&stop_b).expect("tb"),
      mesh_b.spawn_mesh_actor(&stop_b).expect("mb"),
    );
    let da = mesh_a
      .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
      .expect("da");
    let db = mesh_b
      .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
      .expect("db");
    da.remote_core_cache.borrow_mut().insert(1, 1);
    db.remote_core_cache.borrow_mut().insert(1, 1);

    let rx_a = mesh_a.core_kv_rx(1).expect("rx_a");
    let hold_a = Rc::new(RefCell::new(None));
    let hold_a_c = Rc::clone(&hold_a);
    let wa = spawn_local(async move {
      if let Ok(CoreKvCmd::Get { reply, .. }) = rx_a.recv().await {
        *hold_a_c.borrow_mut() = Some(reply);
      }
    });

    let rx_b = mesh_b.core_kv_rx(1).expect("rx_b");
    let hold_b = Rc::new(RefCell::new(None));
    let hold_b_c = Rc::clone(&hold_b);
    let wb = spawn_local(async move {
      if let Ok(CoreKvCmd::Get { reply, .. }) = rx_b.recv().await {
        *hold_b_c.borrow_mut() = Some(reply);
      }
    });

    let da_c = da.clone();
    let req_a = spawn_local(async move { da_c.get(ShardId::new(1), None, b"a").await });
    let db_c = db.clone();
    let req_b = spawn_local(async move { db_c.get(ShardId::new(1), None, b"b").await });
    let wait_dl = Instant::now() + Duration::from_secs(1);
    while hold_a.borrow().is_none() || hold_b.borrow().is_none() {
      assert!(
        Instant::now() < wait_dl,
        "timed out waiting for A and B to park replies"
      );
      sleep(Duration::from_millis(1)).await;
    }

    stop_a.trigger();
    let res_a = timeout(Duration::from_millis(500), req_a)
      .await
      .expect("mesh A request must wake on stop_a")
      .expect("req_a join");
    assert_eq!(res_a, Err(KvRpcErr::NotHeld(ShardId::new(1))));

    // Mesh B must still be healthy and complete its parked request when core 1 replies.
    if let Some(reply) = hold_b.borrow_mut().take() {
      let _ = reply.try_send(Ok(Some(b"b-ok".to_vec())));
    }
    let res_b = timeout(Duration::from_millis(500), req_b)
      .await
      .expect("mesh B request must remain unaffected by stop_a")
      .expect("req_b join")
      .expect("mesh B reply");
    assert_eq!(res_b, Some(b"b-ok".to_vec()));

    stop_b.trigger();
    let _ = (ta.await, ma.await, tb.await, mb.await);
    drop((da, db, mesh_a, mesh_b));
    let _ = (wa.await, wb.await);
  }));
  let _ = fs::remove_dir_all(&dir);
}
