use core::{pin::pin, time::Duration};
use std::rc::Rc;

use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_net::Shutdown;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use anydb_srv::server::{
  node_kv::{DEFAULT_CACHE_REGION_CNT, plan_cache_budget},
  node_topo::{
    M_TOPO_HEARTBEAT, M_TOPO_WAIT_UPDATE, NodePeerRpcHandler, NodeTopoCoord, SVC_TOPO,
    WireHeartbeatReq, WireHeartbeatResp, WireSnapReq, WireSyncResp,
  },
};
use hio::{Runtime, current_net_core, select, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcErr, RpcServer};
use hlc_clock::HlcTs;

#[cfg(feature = "role-obj")]
#[test]
fn rv39_03_dual_core_remote_not_held_clears_only_local_cache_and_keeps_mesh_owner() {
  use std::{
    env, fs, process,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
  use anydb_kv_shard::{HotCfg, ShardMgr};
  use anydb_spi_type::NodeId;
  use anydb_srv::server::{
    node_kv::{CoreKvCmd, KvNodeMesh},
    obj_adapter::{LocalDiskObj, NodeObjStore},
  };
  use hio_cache::{HybridCfg, RegionCfg};

  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rv39-03-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");

  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, 4);
    let topo_h = mesh.topo().spawn_actor(&stop).expect("topo actor");
    let mesh_h = mesh.spawn_mesh_actor(&stop).expect("mesh actor");

    let disk = anydb_obj_disk::DiskObjStore::open(anydb_obj_disk::DiskCfg::new(dir.join("obj")))
      .await
      .expect("open disk obj");
    let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);
    let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
    region_cfg.direct = false;
    region_cfg.fixed_buf_slots = 16;
    let region = open_region_cache(hio::current_driver(), region_cfg)
      .await
      .expect("open cache");
    let cache = HybridCache::with_cfg(
      HybridCfg::new(4 * 1024 * 1024),
      region,
      HybridAdmit::default(),
    );
    let mgr = Rc::new(
      ShardMgr::new(NodeId::new(1), 5_000, obj_store, cache, HotCfg::default()).expect("mgr"),
    );

    let dispatch0 = mesh
      .dispatch_for_core(0, NodeId::new(1), Rc::clone(&mgr))
      .expect("dispatch");
    let rx1 = mesh.core_kv_rx(1).expect("core 1 rx");
    mesh.register_shard_owner(1, 1).await;
    dispatch0.remote_core_cache.borrow_mut().insert(1, 1);

    let srv1 = spawn_local(async move {
      if let Ok(CoreKvCmd::Put { shard, reply, .. }) = rx1.recv().await {
        let _ = reply.try_send(Err(KvRpcErr::NotHeld(shard)));
      }
    });

    let err = dispatch0
      .put(ShardId::new(1), None, b"k".to_vec(), b"v".to_vec())
      .await
      .expect_err("forwarded NotHeld must surface");
    assert_eq!(err, KvRpcErr::NotHeld(ShardId::new(1)));
    assert!(
      dispatch0.remote_core_cache.borrow().get(&1).is_none(),
      "stale remote_core_cache on core 0 must be cleared"
    );
    assert_eq!(
      mesh.lookup_shard_owner(1).await,
      Some(1),
      "core 0 forwarded NotHeld must not wipe core 1 registration in KvMesh"
    );

    let _ = srv1.await;
    stop.trigger();
    let _ = topo_h.await;
    let _ = mesh_h.await;
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rv39_05_peer_rpc_rejects_heartbeat_and_structures_too_many_waiters() {
  use std::net::{IpAddr, Ipv4Addr, SocketAddr};

  #[derive(Clone, Default)]
  struct NoopLocalKv;

  impl KvLocalStore for NoopLocalKv {
    async fn get(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: &[u8],
    ) -> Result<Option<Vec<u8>>, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn put(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: Vec<u8>,
      _: Vec<u8>,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn delete(&self, s: ShardId, _: Option<Epoch>, _: Vec<u8>) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn scan(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: &KvScanReq,
    ) -> Result<Vec<KvScanItem>, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_prepare(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnPrepareReq,
    ) -> Result<KvTxnPrepareResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_commit(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnCommitReq,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_abort(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnAbortReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_status(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnStatusReq,
    ) -> Result<KvTxnStatusResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_unlock(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnUnlockReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_get(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnGetReq,
    ) -> Result<KvTxnGetResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_single_commit(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnPrepareReq,
      _: HlcTs,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_scan(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnScanReq,
    ) -> Result<KvTxnScanResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_lock(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnLockReq,
      _: Option<DeadlineMs>,
    ) -> Result<KvTxnLockResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_unlock_pess(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnUnlockPessReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_delete_range(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvTxnDeleteRangeReq,
    ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn poll_cdc(
      &self,
      s: ShardId,
      _: Option<Epoch>,
      _: KvPollCdcReq,
    ) -> Result<KvPollCdcResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
  }

  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(4);
    let actor_h = coord.spawn_actor(&stop).expect("spawn topo");
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 31)),
    )
    .expect("bind srv");
    let srv_addr = srv_ep.local_addr().expect("srv addr");
    let handler = NodePeerRpcHandler::new(KvRpcHandler::new(NoopLocalKv), coord.clone(), None);
    let srv = RpcServer::new(srv_ep);
    let srv_stop = stop.clone();
    let srv_h = spawn_local(async move {
      let mut fut = pin!(srv.serve(handler));
      let _ = select(srv_stop.wait(), &mut fut).await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 32)),
    )
    .expect("bind cli");
    let rpc = Rc::new(RpcClient::new(
      cli_ep.connect(srv_addr).await.expect("connect"),
    ));

    let hb_err = rpc
      .unary_with_opts::<WireHeartbeatReq, WireHeartbeatResp>(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id: 1,
          incarnation: 1,
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect_err("data port M_TOPO_HEARTBEAT must not fake success");
    assert!(
      matches!(
        hb_err,
        RpcErr::Overloaded | RpcErr::Status { code: 503, .. }
      ),
      "expected 503 ERR_TOPO_UNAVAILABLE (Overloaded), got {hb_err:?}"
    );

    let mut waiters = Vec::with_capacity(256);
    for _ in 0..256 {
      let c = Rc::clone(&rpc);
      waiters.push(spawn_local(async move {
        let _ = c
          .unary_with_opts::<WireSnapReq, WireSyncResp>(
            SVC_TOPO,
            M_TOPO_WAIT_UPDATE,
            &WireSnapReq {
              min_ver: 999,
              wait_ms: 2_000,
            },
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await;
      }));
    }
    for _ in 0..50 {
      if coord.pending_waiter_count().await.unwrap_or(0) >= 256 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(coord.pending_waiter_count().await.expect("cnt"), 256);

    let over_err = rpc
      .unary_with_opts::<WireSnapReq, WireSyncResp>(
        SVC_TOPO,
        M_TOPO_WAIT_UPDATE,
        &WireSnapReq {
          min_ver: 999,
          wait_ms: 2_000,
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect_err("257th waiter must reject with ERR_TOPO_UNAVAILABLE");
    assert!(
      matches!(
        over_err,
        RpcErr::Overloaded | RpcErr::Status { code: 503, .. }
      ),
      "expected 503 ERR_TOPO_UNAVAILABLE (Overloaded) on overflow, got {over_err:?}"
    );

    stop.trigger();
    for h in waiters {
      let _ = h.await;
    }
    let _ = srv_h.await;
    let _ = actor_h.await;
  }));
}

#[test]
fn sf07_plan_cache_budget_aligns_zone_bytes_for_odd_cores_and_mem() {
  const ALIGN: u64 = 64 * 1024;
  const MIN_DISK: u64 = 4 * 1024 * 1024;
  const MAX_DISK: u64 = 512 * 1024 * 1024;

  let cases = [
    (3_usize, 1_000_003_u64 * 1024),
    (7_usize, 3_333_333_u64 * 1024),
    (13_usize, 16_000_001_u64 * 1024),
    (3_usize, 50_000_u64 * 1024),
    (1_usize, 8_u64 * 1024 * 1024 * 1024 + 4096),
  ];
  for (cores, avail_bytes) in cases {
    let plan = plan_cache_budget(cores, Some(avail_bytes)).expect("odd cache budget valid");
    assert_eq!(plan.region_cnt, DEFAULT_CACHE_REGION_CNT);
    assert_eq!(
      plan.region_byte % ALIGN,
      0,
      "region_byte={} must be 64 KiB aligned for cores={cores} avail={avail_bytes}",
      plan.region_byte
    );
    let total = plan.disk_total_cap();
    assert_eq!(
      total,
      plan.region_byte * u64::try_from(plan.region_cnt).expect("region_cnt fits u64")
    );
    assert!(
      (MIN_DISK..=MAX_DISK).contains(&total),
      "disk_total_cap={total} outside [4 MiB, 512 MiB] for cores={cores} avail={avail_bytes}",
    );
  }
}

#[cfg(feature = "role-obj")]
#[test]
fn os4_03_tinylfu_admission_rejects_cold_scan_and_admits_meta_high() {
  use std::{
    env, fs, process,
    rc::Rc,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmit, open_region_cache};
  use anydb_spi_cache::{
    BlockCache, BlockKey, BlockKind, BlockLoader, CacheHint, CachePayload, CacheResult,
  };
  use hio::current_driver;
  use hio_cache::{HybridCfg, RecoverMode, RegionCfg};

  struct PatternLoader;

  impl PatternLoader {
    fn pattern_bytes(&self, key: BlockKey) -> Vec<u8> {
      let byte = u8::try_from(key.block_off / 4096).unwrap_or(0x5A);
      vec![byte; key.block_len as usize]
    }
  }

  impl BlockLoader for PatternLoader {
    async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
      let bytes = self.pattern_bytes(key);
      Ok(CachePayload::Slice(Rc::from(bytes)))
    }
  }

  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-os4-03-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");

  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 256 * 1024);
    region_cfg.direct = false;
    region_cfg.fixed_buf_slots = 16;
    let region = open_region_cache(current_driver(), region_cfg)
      .await
      .expect("open region cache");

    // Small 8 KiB RAM budget (2x 4 KiB blocks) forces eviction into TinyLFU admission.
    let cache = HybridCache::with_cfg(
      HybridCfg::new(8 * 1024).with_write_throttle(128 * 1024 * 1024, 16 * 1024 * 1024),
      region,
      HybridAdmit::from(TinyLfuAdmit::new(256)),
    );
    let loader = PatternLoader;

    // 1. One-shot cold scan of 16x 4 KiB data blocks (64 KiB > 8 KiB RAM):
    // evicted one-hit normal blocks must be rejected by TinyLFU instead of thrashing disk.
    for idx in 0..16_u64 {
      let key = BlockKey {
        shard: ShardId::new(1),
        sst_id: 1,
        block_off: idx * 4096,
        block_len: 4096,
        kind: BlockKind::Data,
      };
      let blk = cache
        .get_or_load(key, &loader, CacheHint::Normal)
        .await
        .expect("load cold block");
      assert_eq!(blk.as_ref().len(), 4096);
    }
    cache.try_drain_writes().await.expect("drain cold writes");
    let after_cold = cache.stats();
    assert!(
      after_cold.write_rejected > 0,
      "TinyLFU must reject one-hit cold scan blocks on eviction (stats={after_cold:?})"
    );
    assert!(
      after_cold.disk_write_bytes < 16 * 4096,
      "cold scan disk writes ({}) must stay well below 64 KiB",
      after_cold.disk_write_bytes
    );

    // 2. MetaHigh blocks (Footer/Index/Filter) must bypass TinyLFU frequency gate and admit 100%,
    // then persist across `cache.close().await` for strict recovery (`RL6_04`).
    let mut meta_keys = Vec::with_capacity(4);
    for idx in 100..104_u64 {
      let key = BlockKey {
        shard: ShardId::new(1),
        sst_id: 2,
        block_off: idx * 4096,
        block_len: 4096,
        kind: BlockKind::Meta,
      };
      let blk = cache
        .get_or_load(key, &loader, CacheHint::MetaHigh)
        .await
        .expect("load meta block");
      assert_eq!(blk.as_ref().len(), 4096);
      meta_keys.push(key);
    }
    // Evict MetaHigh entries out of the 8 KiB RAM tier using another short burst.
    for idx in 200..204_u64 {
      let key = BlockKey {
        shard: ShardId::new(1),
        sst_id: 3,
        block_off: idx * 4096,
        block_len: 4096,
        kind: BlockKind::Data,
      };
      let _ = cache
        .get_or_load(key, &loader, CacheHint::Normal)
        .await
        .expect("evict meta");
    }
    // Evict surviving `S3Fifo::Main` MetaHigh entries through `TinyLfuAdmit` before closing.
    cache.set_mem_max_byte(0);
    cache.close().await.expect("close hybrid cache cleanly");
    drop(cache);

    let mut recover_cfg = RegionCfg::new(dir.join("cache"), 4, 256 * 1024);
    recover_cfg.direct = false;
    recover_cfg.fixed_buf_slots = 16;
    recover_cfg.recover_mode = RecoverMode::Strict;
    let recovered_disk = open_region_cache(current_driver(), recover_cfg)
      .await
      .expect("strict recover region");
    let recovered = HybridCache::with_cfg(
      HybridCfg::new(8 * 1024),
      recovered_disk,
      HybridAdmit::from(TinyLfuAdmit::new(256)),
    );
    for key in meta_keys {
      let hit = recovered
        .get(key)
        .await
        .expect("read meta after strict recovery")
        .expect("MetaHigh block must be admitted and durable after close()");
      assert_eq!(hit.as_ref()[0], u8::try_from(key.block_off / 4096).unwrap());
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}
