//! Unit tests for zero-copy local fast-path dispatch and cross-core `NotHeld` isolation (`RV39_03`).

#![cfg(all(feature = "role-obj", feature = "role-kv"))]
#![recursion_limit = "256"]

use core::cell::Cell;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_rpc::{KvLocalStore, KvRpcErr, KvTxnPrepareItem, KvTxnPrepareReq};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_type::{NodeId, ShardId};
use anydb_srv::server::{
  node_kv::{CoreKvCmd, KvNodeMesh, NodeCoreKvDispatch, NodeShardMgr},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{Runtime, current_driver, spawn_local};
use hio_cache::{HybridCfg, RegionCfg};
use hio_chan::{MAsyncRx, mpmc};
use hlc_clock::HlcTs;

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

// SAFETY: Delegates all allocations directly to `System` and only records counts thread-locally when enabled.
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

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rv39-03-{tag}-{}-{nonce}", process::id()));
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

async fn local_fast_path_put_stage(mesh: &KvNodeMesh, dispatch0: &NodeCoreKvDispatch) {
  // Pre-allocate large payloads before arming allocation tracking.
  let big_key = vec![0xAA_u8; 96 * 1024];
  let big_val = vec![0xBB_u8; 128 * 1024];

  Box::pin(mesh.register_shard_owner(0, 0)).await;
  begin_large_alloc_tracking();
  let put_res = Box::pin(dispatch0.put(ShardId::new(0), None, big_key, big_val)).await;
  let put_large_allocs = end_large_alloc_tracking();

  assert_eq!(put_res, Err(KvRpcErr::NotHeld(ShardId::new(0))));
  assert_eq!(
    put_large_allocs, 0,
    "local fast-path `put` must move payloads without extra clones"
  );
  assert_eq!(
    Box::pin(mesh.lookup_shard_owner(0)).await,
    None,
    "local NotHeld removes only local core 0 registration"
  );
}

async fn local_fast_path_txn_prepare_stage(mesh: &KvNodeMesh, dispatch0: &NodeCoreKvDispatch) {
  // Prepare a large `KvTxnPrepareReq` and verify zero extra clone on local fast path.
  let prep_req = KvTxnPrepareReq {
    shard_id: 0,
    epoch: None,
    txn_id: 7,
    start_ms: 10,
    start_log: 0,
    primary_key: vec![0xCC_u8; 64 * 1024],
    is_primary: true,
    lock_ttl_ms: 1_000,
    item_li: vec![KvTxnPrepareItem::from_parts(
      vec![0xDD_u8; 64 * 1024],
      WriteOp::Put(vec![0xEE_u8; 128 * 1024]),
      WriteCond::None,
      0,
      HlcTs::new(10, 0),
    )],
  };

  Box::pin(mesh.register_shard_owner(0, 0)).await;
  begin_large_alloc_tracking();
  let prep_res = Box::pin(dispatch0.txn_prepare(ShardId::new(0), None, prep_req)).await;
  let prep_large_allocs = end_large_alloc_tracking();

  assert_eq!(prep_res, Err(KvRpcErr::NotHeld(ShardId::new(0))));
  assert_eq!(
    prep_large_allocs, 0,
    "local fast-path `txn_prepare` must move request without extra clones"
  );
}

async fn run_local_fast_path_zero_clone(dir: &Path) {
  let stop = Shutdown::new();
  let mesh = KvNodeMesh::new(2, 4);
  let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
  let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");
  let mgr = Box::pin(make_shard_mgr(dir)).await;
  let dispatch0 = mesh
    .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
    .expect("dispatch");

  Box::pin(local_fast_path_put_stage(&mesh, &dispatch0)).await;
  Box::pin(local_fast_path_txn_prepare_stage(&mesh, &dispatch0)).await;

  stop.trigger();
  let _ = topo_h.await;
  let _ = mesh_h.await;
}

#[test]
fn rv39_03_local_fast_path_put_and_txn_prepare_perform_zero_extra_clones() {
  let dir = unique_dir("zero-clone");
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(run_local_fast_path_zero_clone(&dir)));
  let _ = fs::remove_dir_all(&dir);
}

async fn cross_core_not_held_put_stage(
  mesh: &KvNodeMesh,
  dispatch0: &NodeCoreKvDispatch,
  rx1: MAsyncRx<mpmc::Ring<CoreKvCmd>>,
) {
  let srv1 = spawn_local(Box::pin(async move {
    if let Ok(CoreKvCmd::Put { shard, reply, .. }) = rx1.recv().await {
      let _ = reply.try_send(Err(KvRpcErr::NotHeld(shard)));
    }
    // Drop `rx1` on exit to also test channel-closed forwarding below.
  }));

  let put_err = Box::pin(dispatch0.put(ShardId::new(1), None, b"k".to_vec(), b"v".to_vec()))
    .await
    .expect_err("forwarded NotHeld must surface");
  assert_eq!(put_err, KvRpcErr::NotHeld(ShardId::new(1)));
  assert!(
    dispatch0.remote_core_cache.borrow().get(&1).is_none(),
    "core 0 must evict only its own stale remote_core_cache entry"
  );
  assert_eq!(
    Box::pin(mesh.lookup_shard_owner(1)).await,
    Some(1),
    "cross-core NotHeld on core 0 must never erase core 1 KvMesh registration"
  );

  let _ = srv1.await;
}

async fn cross_core_closed_mailbox_stage(mesh: &KvNodeMesh, dispatch0: &NodeCoreKvDispatch) {
  // Closed sibling receiver / failed forward must likewise clear only local cache.
  // Replace core 1's sender on a cloned dispatcher with a closed channel because
  // `KvNodeMesh` still holds its own `kv_rx_li` clone while `mesh` stays alive.
  let mut dispatch0_closed = NodeCoreKvDispatch::clone(dispatch0);
  let (closed_tx, closed_rx) = mpmc::bounded_async(1);
  drop(closed_rx);
  dispatch0_closed.kv_tx_li[1] = closed_tx;
  dispatch0_closed.remote_core_cache.borrow_mut().insert(1, 1);
  let del_err = Box::pin(dispatch0_closed.delete(ShardId::new(1), None, b"k".to_vec()))
    .await
    .expect_err("closed sibling mailbox must surface NotHeld");
  assert_eq!(del_err, KvRpcErr::NotHeld(ShardId::new(1)));
  assert!(
    dispatch0_closed
      .remote_core_cache
      .borrow()
      .get(&1)
      .is_none(),
    "closed sibling forward must still clear local remote_core_cache"
  );
  assert_eq!(
    Box::pin(mesh.lookup_shard_owner(1)).await,
    Some(1),
    "closed sibling forward must not erase core 1 KvMesh registration"
  );
}

async fn run_cross_core_not_held(dir: &Path) {
  let stop = Shutdown::new();
  let mesh = KvNodeMesh::new(2, 4);
  let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
  let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");
  let mgr = Box::pin(make_shard_mgr(dir)).await;

  let dispatch0 = mesh
    .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
    .expect("dispatch");
  let rx1 = mesh.core_kv_rx(1).expect("core 1 rx");

  // Sibling core 1 owns shard 1 in `KvMesh`; core 0 also caches core 1.
  Box::pin(mesh.register_shard_owner(1, 1)).await;
  dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

  Box::pin(cross_core_not_held_put_stage(&mesh, &dispatch0, rx1)).await;
  Box::pin(cross_core_closed_mailbox_stage(&mesh, &dispatch0)).await;

  stop.trigger();
  let _ = topo_h.await;
  let _ = mesh_h.await;
}

#[test]
fn rv39_03_cross_core_not_held_clears_only_local_cache_and_keeps_mesh_owner() {
  let dir = unique_dir("cross-not-held");
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(run_cross_core_not_held(&dir)));
  let _ = fs::remove_dir_all(&dir);
}
