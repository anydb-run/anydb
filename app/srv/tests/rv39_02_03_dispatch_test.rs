//! Additional RV39_03 / RV39_02 zero-copy fast-path regressions across remaining KvLocalStore RPCs.
#![recursion_limit = "256"]
#![cfg(all(feature = "role-obj", feature = "role-kv"))]

use core::cell::Cell;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnAbortReq, KvTxnDeleteRangeReq, KvTxnGetReq,
  KvTxnLockReq, KvTxnPrepareItem, KvTxnPrepareReq, KvTxnUnlockPessReq, KvTxnUnlockReq,
  LOCK_MODE_EXCLUSIVE, LOCK_WAIT_NO_WAIT, TXN_DECISION_COMMITTED,
};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_type::{NodeId, ShardId};
use anydb_srv::server::{
  node_kv::{KvNodeMesh, NodeShardMgr},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{Runtime, current_driver};
use hio_cache::{HybridCfg, RegionCfg};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const LARGE_PAYLOAD_THRESHOLD: usize = 64 * 1024;

thread_local! {
  static TRACK_LARGE_ALLOCS: Cell<bool> = const { Cell::new(false) };
  static LARGE_ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

fn record_large_alloc(size: usize) {
  if size >= LARGE_PAYLOAD_THRESHOLD {
    let _ = TRACK_LARGE_ALLOCS.try_with(|track| {
      if track.get() {
        let _ = LARGE_ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
      }
    });
  }
}

fn begin_large_alloc_tracking() {
  LARGE_ALLOC_CNT.with(|cnt| cnt.set(0));
  TRACK_LARGE_ALLOCS.with(|track| track.set(true));
}

fn end_large_alloc_tracking() -> usize {
  TRACK_LARGE_ALLOCS.with(|track| track.set(false));
  LARGE_ALLOC_CNT.with(Cell::get)
}

struct CountingAlloc;

// SAFETY: Delegates all allocations directly to `System` and only tracks large sizes when armed.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_large_alloc(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::alloc` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` invariants for pointers allocated via `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_large_alloc(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_large_alloc(new_size);
    // SAFETY: Caller upholds `GlobalAlloc::realloc` invariants; forwarded directly to `System`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn unique_dir(tag: &str) -> TestResult<PathBuf> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-rv39-02-03-extra-{tag}-{}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

async fn make_shard_mgr(dir: &Path) -> TestResult<NodeShardMgr> {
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
fn rv39_03_remaining_kv_local_store_fast_paths_perform_zero_extra_clones() -> TestResult {
  let dir = unique_dir("all-fast-paths")?;
  let rt = Runtime::new()?;
  let res: TestResult = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop)?;
    let mesh_h = mesh.spawn_mesh_actor(&stop)?;
    let mgr = make_shard_mgr(&dir).await?;
    let dispatch0 = mesh.dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))?;
    let sid = ShardId::new(0);

    let big_del_key = vec![0x11_u8; 96 * 1024];
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let del_res = dispatch0.delete(sid, None, big_del_key).await;
    let del_allocs = end_large_alloc_tracking();
    assert_eq!(del_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(del_allocs, 0);

    let abort_req = KvTxnAbortReq {
      shard_id: 0,
      epoch: None,
      txn_id: 1,
      start_ms: 10,
      start_log: 0,
      primary_key: vec![0x22_u8; 96 * 1024],
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let abort_res = dispatch0.txn_abort(sid, None, abort_req).await;
    let abort_allocs = end_large_alloc_tracking();
    assert_eq!(abort_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(abort_allocs, 0);

    let unlock_req = KvTxnUnlockReq {
      shard_id: 0,
      epoch: None,
      txn_id: 2,
      start_ms: 10,
      start_log: 0,
      key_li: vec![vec![0x33_u8; 96 * 1024]],
      decision_kind: TXN_DECISION_COMMITTED,
      commit_ms: 20,
      commit_log: 0,
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let unlock_res = dispatch0.txn_unlock(sid, None, unlock_req).await;
    let unlock_allocs = end_large_alloc_tracking();
    assert_eq!(unlock_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(unlock_allocs, 0);

    let txn_get_req = KvTxnGetReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      key: vec![0x44_u8; 96 * 1024],
      // Unleased `txn_get` only permits `HlcTs::LATEST` (`u64::MAX`, `u32::MAX`).
      read_ms: u64::MAX,
      read_log: u32::MAX,
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let get_res = dispatch0.txn_get(sid, None, txn_get_req).await;
    let get_allocs = end_large_alloc_tracking();
    assert_eq!(get_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(get_allocs, 0);

    let single_req = KvTxnPrepareReq {
      shard_id: 0,
      epoch: None,
      txn_id: 3,
      start_ms: 20,
      start_log: 0,
      primary_key: vec![0x55_u8; 96 * 1024],
      is_primary: true,
      lock_ttl_ms: 1_000,
      item_li: vec![KvTxnPrepareItem::from_parts(
        vec![0x66_u8; 96 * 1024],
        WriteOp::Put(vec![0x77_u8; 128 * 1024]),
        WriteCond::None,
        0,
        HlcTs::new(20, 0),
      )],
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let single_res = dispatch0
      .txn_single_commit(sid, None, single_req, HlcTs::new(21, 0))
      .await;
    let single_allocs = end_large_alloc_tracking();
    assert_eq!(single_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(single_allocs, 0);

    let lock_req = KvTxnLockReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      txn_id: 4,
      key_li: vec![vec![0x88_u8; 96 * 1024]],
      primary_key: vec![0x99_u8; 96 * 1024],
      mode: LOCK_MODE_EXCLUSIVE,
      wait: LOCK_WAIT_NO_WAIT,
      lease_ttl_ms: 1_000,
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let lock_res = dispatch0.txn_lock(sid, None, lock_req, None).await;
    let lock_allocs = end_large_alloc_tracking();
    assert_eq!(lock_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(lock_allocs, 0);

    let pess_unlock_req = KvTxnUnlockPessReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      txn_id: 4,
      key_li: vec![vec![0xAA_u8; 96 * 1024]],
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let pess_res = dispatch0.txn_unlock_pess(sid, None, pess_unlock_req).await;
    let pess_allocs = end_large_alloc_tracking();
    assert_eq!(pess_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(pess_allocs, 0);

    let del_range_req = KvTxnDeleteRangeReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      start: vec![0xBB_u8; 96 * 1024],
      end: vec![0xCC_u8; 96 * 1024],
      check_only: false,
    };
    mesh.register_shard_owner(0, 0).await;
    begin_large_alloc_tracking();
    let dr_res = dispatch0.txn_delete_range(sid, None, del_range_req).await;
    let dr_allocs = end_large_alloc_tracking();
    assert_eq!(dr_res, Err(KvRpcErr::NotHeld(sid)));
    assert_eq!(dr_allocs, 0);

    stop.trigger();
    let _ = topo_h.await;
    let _ = mesh_h.await;
    Ok(())
  }));
  let _ = fs::remove_dir_all(&dir);
  res
}
