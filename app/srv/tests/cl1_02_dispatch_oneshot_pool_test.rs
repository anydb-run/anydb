//! Regression tests for pooled oneshot replies on `NodeCoreKvDispatch` routing and control paths.

#![cfg(all(feature = "role-obj", feature = "role-kv"))]
#![recursion_limit = "256"]

use core::{cell::Cell, error::Error as CoreError, time::Duration};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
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
use hio::{Runtime, current_driver, spawn_local, time::sleep};
use hio_cache::{HybridCfg, RegionCfg};

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-cl1-02-pool-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn make_shard_mgr(dir: &Path) -> Result<NodeShardMgr, Box<dyn CoreError>> {
  let disk = anydb_obj_disk::DiskObjStore::open(anydb_obj_disk::DiskCfg::new(dir.join("obj")))
    .await
    .map_err(|err| format!("open disk obj failed: {err}"))?;
  let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);
  let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
  region_cfg.direct = false;
  region_cfg.fixed_buf_slots = 16;
  let region = open_region_cache(current_driver(), region_cfg)
    .await
    .map_err(|err| format!("open cache failed: {err}"))?;
  let cache = HybridCache::with_cfg(
    HybridCfg::new(4 * 1024 * 1024),
    region,
    HybridAdmit::default(),
  );
  Ok(Rc::new(ShardMgr::new(
    NodeId::new(1),
    5_000,
    obj_store,
    cache,
    HotCfg::default(),
  )?))
}

#[test]
fn cl1_02_dispatch_lookup_and_forward_reuse_pooled_oneshot_replies()
-> Result<(), Box<dyn CoreError>> {
  let dir = unique_dir("lookup");
  let rt = Runtime::new()?;
  let res: Result<(), Box<dyn CoreError>> = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop)?;
    let mesh_h = mesh.spawn_mesh_actor(&stop)?;
    let mgr = make_shard_mgr(&dir).await?;
    let dispatch0 = mesh.dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))?;
    mesh.register_shard_owner(1, 1).await;

    let rx1 = mesh.core_kv_rx(1).ok_or("missing core 1 kv receiver")?;
    let held_cnt = Rc::new(Cell::new(0_usize));
    let park_cnt = Rc::clone(&held_cnt);
    let worker = spawn_local(async move {
      let mut parked = Vec::new();
      while let Ok(cmd) = rx1.recv().await {
        if let CoreKvCmd::Get { key, reply, .. } = cmd {
          if key.starts_with(b"hold-") {
            parked.push(reply);
            park_cnt.set(park_cnt.get().saturating_add(1));
          } else {
            let _ = reply.try_send(Ok(Some(key)));
          }
        }
      }
      drop(parked);
    });

    let shard = ShardId::new(1);
    for round in 0..128_u32 {
      // Force the cross-core `LookupShard` mesh path on every round.
      dispatch0.remote_core_cache.borrow_mut().remove(&shard.0);
      let key = format!("lookup-{round}").into_bytes();
      let got = dispatch0.get(shard, None, &key).await?;
      assert_eq!(got, Some(key));
      assert_eq!(mesh.lookup_shard_owner(shard.0).await, Some(1));
    }

    // Park pooled forward replies and verify stop-aware receive wakes every waiter.
    dispatch0.remote_core_cache.borrow_mut().insert(shard.0, 1);
    let mut waiters = Vec::new();
    for idx in 0..4_u32 {
      let d = dispatch0.clone();
      let key = format!("hold-{idx}").into_bytes();
      waiters.push(spawn_local(async move { d.get(shard, None, &key).await }));
    }
    let mut waited = 0_u32;
    while held_cnt.get() < 4 && waited < 200 {
      sleep(Duration::from_millis(1)).await;
      waited = waited.saturating_add(1);
    }
    assert_eq!(held_cnt.get(), 4, "all parked replies must arrive");

    stop.trigger();
    for waiter in waiters {
      let res = waiter.await?;
      assert_eq!(res, Err(KvRpcErr::NotHeld(shard)));
    }
    let _ = topo_h.await;
    let _ = mesh_h.await;
    drop(dispatch0);
    drop(mesh);
    let _ = worker.await;
    Ok(())
  }));
  let _ = fs::remove_dir_all(&dir);
  res
}
