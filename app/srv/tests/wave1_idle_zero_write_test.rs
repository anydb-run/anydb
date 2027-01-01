//! Wave-1 regression tests for idle zero-write behavior across safepoint, compact_sched, and ec_scrub.

#[cfg(all(feature = "role-kv", feature = "role-compact"))]
mod kv_idle {
  use core::{cell::Cell, error::Error as StdError, future::Future, time::Duration};
  use std::rc::Rc;

  use anydb_kv_compact_spi::CompactionsStore;
  use anydb_kv_shard::{
    CoverageMember, CoverageRoster, HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView,
    ShardMgr,
  };
  use anydb_kv_txn::{encode_mvcc_key, encode_mvcc_val};
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_spi_cache::{
    AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult,
    CacheStat,
  };
  use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
  use anydb_spi_kv::WriteOp;
  use anydb_spi_obj::{
    DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
    ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
    UnsupportedPinned,
  };
  use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
  use anydb_srv::{
    config::{FileCfg, build_cfg, configure_cmd},
    server::node_kv::{
      authorized_gc_safe_point,
      safepoint::{SafepointFloorMode, drive_safepoint_round_with_step},
      scope_for_shard, spawn_shard_compact_loop,
    },
  };
  use clap_args::clap::Command;
  use hio::{PlatDriver, Runtime, time::sleep};
  use hio_buf::AlignedBuf;
  use hlc_clock::HlcTs;

  type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

  #[derive(Clone, Default)]
  struct PassThroughCache;

  impl BlockCache for PassThroughCache {
    type Block = Rc<[u8]>;

    async fn get(&self, _key: BlockKey) -> CacheResult<Option<Self::Block>> {
      Ok(None)
    }

    async fn get_or_load<L: BlockLoader>(
      &self,
      key: BlockKey,
      loader: &L,
      _hint: CacheHint,
    ) -> CacheResult<Self::Block> {
      match loader.load_payload(key).await? {
        CachePayload::Slice(slice) => Ok(slice),
        CachePayload::Aligned(buf) => Ok(Rc::from(buf.as_slice())),
      }
    }

    fn put(
      &self,
      _key: BlockKey,
      _data: AlignedBuf,
      _hint: CacheHint,
    ) -> CacheResult<AdmitDecision> {
      Ok(AdmitDecision::Reject)
    }

    fn invalidate(&self, _key: BlockKey) -> CacheResult<bool> {
      Ok(false)
    }

    fn stat(&self) -> CacheStat {
      CacheStat::default()
    }
  }

  #[derive(Clone, Default)]
  struct TrackKvObj {
    inner: MemObjStore,
    guard_puts: Rc<Cell<usize>>,
    head_acmp_gets: Rc<Cell<usize>>,
    list_pages: Rc<Cell<usize>>,
  }

  impl TrackKvObj {
    fn reset_counts(&self) {
      self.guard_puts.set(0);
      self.head_acmp_gets.set(0);
      self.list_pages.set(0);
    }
  }

  impl ObjStore for TrackKvObj {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      if key.as_str().ends_with("/read.guard") {
        self.guard_puts.set(self.guard_puts.get() + 1);
      }
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      if key.as_str().ends_with("/head.acmp") {
        self.head_acmp_gets.set(self.head_acmp_gets.get() + 1);
      }
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
      self.inner.delete(key, cond).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.list_pages.set(self.list_pages.get() + 1);
      self.inner.list_page(req).await
    }

    async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
      self.inner.read_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  impl ObjStreamStore for TrackKvObj {
    type PinnedFile = UnsupportedPinned;

    async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
      &self,
      init: StreamPutInit,
      next_chunk: F,
    ) -> ObjResult<ObjMeta> {
      self.inner.put_stream(init, next_chunk).await
    }

    async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
      &self,
      req: StreamGetReq,
      on_chunk: F,
    ) -> ObjResult<u64> {
      self.inner.get_stream(req, on_chunk).await
    }
  }

  #[derive(Clone)]
  struct SimLeaseAuth {
    clock_ms: Rc<Cell<u64>>,
    fenced_epoch: Rc<Cell<Epoch>>,
    serviceable: Rc<Cell<Option<LeaseGrant>>>,
    seq: Rc<Cell<u64>>,
  }

  impl SimLeaseAuth {
    fn new(clock_ms: Rc<Cell<u64>>) -> Self {
      Self {
        clock_ms,
        fenced_epoch: Rc::new(Cell::new(Epoch(0))),
        serviceable: Rc::new(Cell::new(None)),
        seq: Rc::new(Cell::new(0)),
      }
    }

    fn stale(&self, epoch: Epoch) -> DriverErr {
      DriverErr::StaleEpoch {
        expected: self.fenced_epoch.get(),
        actual: epoch,
      }
    }

    fn grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> LeaseGrant {
      LeaseGrant {
        shard,
        owner,
        epoch,
        expire_ms: DeadlineMs(self.clock_ms.get().saturating_add(ttl_ms)),
      }
    }
  }

  impl LeaseAuthority for SimLeaseAuth {
    async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
      let epoch = Epoch(self.fenced_epoch.get().0.saturating_add(1));
      self.fenced_epoch.set(epoch);
      self.serviceable.set(None);
      self.seq.set(0);
      let mut g = self.grant(shard, owner, epoch, 0);
      g.expire_ms = DeadlineMs(0);
      Ok(g)
    }

    async fn publish(
      &mut self,
      shard: ShardId,
      owner: NodeId,
      epoch: Epoch,
      ttl_ms: u64,
    ) -> DriverResult<LeaseGrant> {
      if self.fenced_epoch.get() != epoch {
        return Err(self.stale(epoch));
      }
      self.seq.set(self.seq.get().saturating_add(1));
      let g = self.grant(shard, owner, epoch, ttl_ms);
      self.serviceable.set(Some(g));
      Ok(g)
    }

    async fn renew(
      &mut self,
      shard: ShardId,
      owner: NodeId,
      epoch: Epoch,
      prev_gen: u64,
      ttl_ms: u64,
    ) -> DriverResult<LeaseGrant> {
      if self.fenced_epoch.get() != epoch || self.seq.get() != prev_gen {
        return Err(self.stale(epoch));
      }
      self.seq.set(self.seq.get().saturating_add(1));
      let g = self.grant(shard, owner, epoch, ttl_ms);
      self.serviceable.set(Some(g));
      Ok(g)
    }

    async fn revoke(
      &mut self,
      _shard: ShardId,
      _owner: NodeId,
      epoch: Epoch,
      seq: u64,
    ) -> DriverResult<()> {
      if self.fenced_epoch.get() != epoch || self.seq.get() != seq {
        return Err(self.stale(epoch));
      }
      self.serviceable.set(None);
      Ok(())
    }

    async fn sync_view(&self, _shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
      let fenced_epoch = self.fenced_epoch.get();
      if fenced_epoch.0 == 0 {
        return Ok(None);
      }
      Ok(Some((
        ShardAuthView {
          fenced_epoch,
          serviceable: self.serviceable.get(),
        },
        self.seq.get(),
      )))
    }
  }

  #[test]
  fn wave1_safepoint_idle_zero_read_guard_writes_and_keeps_auth_floor_alive() -> TestResult {
    Runtime::new()?.block_on(Box::pin(async {
      let obj = TrackKvObj::default();
      let clock = Rc::new(Cell::new(1_000_000_u64));
      let mgr: Rc<ShardMgr<TrackKvObj, PlatDriver, PassThroughCache>> = Rc::new(
        ShardMgr::new_with_cache(
          NodeId(1),
          5_000_000,
          obj.clone(),
          PassThroughCache,
          HotCfg::default(),
        )?
        .with_clock_ms(Rc::clone(&clock)),
      );
      let mut client =
        RemoteLeaseClient::new(Rc::clone(&mgr), SimLeaseAuth::new(Rc::clone(&clock)));
      let shard_id = ShardId(701);
      let epoch = client.acquire(shard_id).await?.epoch;
      mgr
        .set_coverage_roster(
          shard_id,
          epoch,
          CoverageRoster {
            coverage_ver: 1,
            member_li: vec![CoverageMember {
              node_id: NodeId(1),
              core_id: 0,
              keyspace_id: 0,
            }],
          },
        )
        .await?;

      let cluster = MockKvCluster::new();
      let codec = cluster.register_keyspace("wave1_sp")?;
      let kv = cluster.scoped(codec);

      // Initial round publishes read.guard once and authorizes the floor.
      obj.reset_counts();
      let init_rep = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      assert_eq!(init_rep.advanced_shard_cnt, 1);
      assert_eq!(obj.guard_puts.get(), 1);
      assert!(authorized_gc_safe_point(&mgr, shard_id, epoch).is_some());

      // Advance across 3x REPORT_TTL_MS (180s) in 15s steps while idle:
      // zero read.guard writes, yet authorized_gc_floor stays valid at every step.
      obj.reset_counts();
      for _ in 0..12 {
        clock.set(clock.get() + 15_000);
        let rep = drive_safepoint_round_with_step(
          &mgr,
          &kv,
          SafepointFloorMode::PureKvFallback,
          clock.get(),
          60_000,
        )
        .await?;
        assert_eq!(rep.advanced_shard_cnt, 1);
        assert!(
          authorized_gc_safe_point(&mgr, shard_id, epoch).is_some(),
          "authorized_gc_floor must never expire across 60s REPORT_TTL_MS while idle"
        );
      }
      assert_eq!(
        obj.guard_puts.get(),
        0,
        "idle shard must perform 0 read.guard disk writes across 180s"
      );

      // Write a key + tombstone SST and advance past retention: floor must advance promptly.
      let engine = mgr.engine_live(shard_id)?;
      let write_ts = HlcTs::new(clock.get(), 0);
      engine
        .put(
          encode_mvcc_key(b"w1-tomb", write_ts),
          encode_mvcc_val(&WriteOp::Delete),
        )
        .await?;
      assert!(engine.flush().await?.is_some());

      let before_floor = mgr.read_floor(shard_id, epoch)?;
      clock.set(clock.get() + 700_000);
      let after_rep = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      assert_eq!(after_rep.advanced_shard_cnt, 1);
      assert_eq!(
        obj.guard_puts.get(),
        1,
        "tombstone write + floor advance must persist read.guard promptly"
      );
      assert!(mgr.read_floor(shard_id, epoch)? > before_floor);
      Ok(())
    }))
  }

  #[test]
  fn wave1_compact_sched_idle_zero_get_and_wakes_on_tombstone_flush() -> TestResult {
    Runtime::new()?.block_on(Box::pin(async {
      let obj = TrackKvObj::default();
      let clock = Rc::new(Cell::new(100_000_u64));
      let mgr: Rc<ShardMgr<TrackKvObj, PlatDriver, PassThroughCache>> = Rc::new(
        ShardMgr::new_with_cache(
          NodeId(1),
          5_000_000,
          obj.clone(),
          PassThroughCache,
          HotCfg::default(),
        )?
        .with_clock_ms(Rc::clone(&clock)),
      );
      let mut client =
        RemoteLeaseClient::new(Rc::clone(&mgr), SimLeaseAuth::new(Rc::clone(&clock)));
      let shard_id = ShardId(702);
      let _ = client.acquire(shard_id).await?;

      let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
      let mut cfg = build_cfg(&matches, FileCfg::default())?;
      cfg.node.compact_poll_ms = 10;

      let stop = Shutdown::new();
      let handle = spawn_shard_compact_loop(&cfg, obj.clone(), Rc::clone(&mgr), &stop)?;

      // Allow initial round to settle, then reset counters and wait through idle backoff.
      sleep(Duration::from_millis(60)).await;
      obj.reset_counts();
      sleep(Duration::from_millis(200)).await;
      assert_eq!(
        obj.head_acmp_gets.get(),
        0,
        "idle shard compact poller must perform 0 head.acmp GETs once fingerprinted"
      );
      assert_eq!(
        obj.list_pages.get(),
        0,
        "idle shard compact poller must perform 0 list_page scans"
      );

      // Flush an SST with tombstones: poller must wake up and schedule a compaction job.
      let engine = mgr.engine_live(shard_id)?;
      for idx in 0..8_u8 {
        engine
          .put(
            encode_mvcc_key(&[b't', idx], HlcTs::new(50_000, 0)),
            encode_mvcc_val(&WriteOp::Delete),
          )
          .await?;
      }
      assert!(engine.flush().await?.is_some());

      let scope = scope_for_shard(shard_id);
      let store = CompactionsStore::new(obj.clone(), scope.as_str()).with_shard(shard_id);
      let mut scheduled = false;
      for _ in 0..40 {
        sleep(Duration::from_millis(20)).await;
        if !store.load_latest().await?.job_li.is_empty() {
          scheduled = true;
          break;
        }
      }
      stop.trigger();
      let _ = handle.await;
      assert!(
        scheduled,
        "tombstone SST flush must wake idle compact poller promptly"
      );
      Ok(())
    }))
  }
}

#[cfg(feature = "role-obj")]
mod obj_idle {
  use core::{cell::Cell, error::Error as StdError, future::Future, time::Duration};
  use std::{cell::RefCell, rc::Rc};

  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_obj_pool::{
    ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
  };
  use anydb_spi_obj::{
    DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
    ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
    UnsupportedPinned,
  };
  use anydb_spi_type::{Epoch, PoolId, SetId};
  use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
  use hio::{Runtime, time::sleep};

  type TestResult<T = ()> = Result<T, Box<dyn StdError>>;
  type HeadStopHook = Option<(String, Shutdown, Rc<Cell<bool>>)>;

  const SCRUB_CURSOR_KEY: &str = "sys/heal/scrub_cursor/v1";
  const PART_KEY_PREFIX: &str = "sys/heal/part/";

  #[derive(Clone, Default)]
  struct ScrubPutDrive {
    inner: MemObjStore,
    cursor_puts: Rc<Cell<usize>>,
    part_puts: Rc<Cell<usize>>,
    stop_on_head: Rc<RefCell<HeadStopHook>>,
  }

  impl ScrubPutDrive {
    fn reset_puts(&self) {
      self.cursor_puts.set(0);
      self.part_puts.set(0);
    }
  }

  impl ObjStore for ScrubPutDrive {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      if key.as_str() == SCRUB_CURSOR_KEY {
        self.cursor_puts.set(self.cursor_puts.get() + 1);
      } else if key.as_str().starts_with(PART_KEY_PREFIX) {
        self.part_puts.set(self.part_puts.get() + 1);
      }
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      if let Some((pat, stop, hit)) = self.stop_on_head.borrow().as_ref()
        && key.as_str().contains(pat.as_str())
      {
        hit.set(true);
        stop.trigger();
      }
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
      self.inner.delete(key, cond).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }

    async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
      self.inner.read_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  impl ObjStreamStore for ScrubPutDrive {
    type PinnedFile = UnsupportedPinned;

    async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
      &self,
      init: StreamPutInit,
      next_chunk: F,
    ) -> ObjResult<ObjMeta> {
      self.inner.put_stream(init, next_chunk).await
    }

    async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
      &self,
      req: StreamGetReq,
      on_chunk: F,
    ) -> ObjResult<u64> {
      self.inner.get_stream(req, on_chunk).await
    }
  }

  fn make_pool_cfg() -> (PoolCfg<ScrubPutDrive>, Vec<ScrubPutDrive>) {
    let mut profile = single_drive_profile(4 * 4096);
    profile.data_cnt = 4;
    profile.parity_cnt = 2;
    let drives: Vec<ScrubPutDrive> = (0..profile.total_cnt())
      .map(|_| ScrubPutDrive::default())
      .collect();
    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, s)| DriveSpec::new(format!("w1-scrub-d{i}"), s.clone()))
      .collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      profile,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    (cfg, drives)
  }

  #[test]
  fn wave1_ec_scrub_skips_none_to_none_and_clears_some_to_none() -> TestResult {
    Runtime::new()?.block_on(Box::pin(async {
      let meta = MemObjStore::new();
      let (cfg, drives) = make_pool_cfg();
      let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

      // Empty cluster + recovery sweep + multiple scrub rounds must produce 0 cursor/part writes.
      let stop_empty = Shutdown::new();
      let idle_cfg = ObjHealLoopCfg {
        scrub_interval: Duration::from_millis(15),
        startup_cooldown: Duration::ZERO,
        scrub_batch: 16,
        max_scrub_batch: 16,
        ..ObjHealLoopCfg::default()
      };
      let h_empty = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop_empty, idle_cfg.clone())?;
      pool.notify_recovery_sweep();
      sleep(Duration::from_millis(100)).await;
      stop_empty.trigger();
      h_empty.await??;

      let empty_cursor_puts: usize = drives.iter().map(|d| d.cursor_puts.get()).sum();
      let empty_part_puts: usize = drives.iter().map(|d| d.part_puts.get()).sum();
      assert_eq!(
        empty_cursor_puts, 0,
        "None -> None must skip scrub_cursor writes"
      );
      assert_eq!(empty_part_puts, 0, "empty cluster must skip part writes");

      // Single-page healthy scrub must also produce 0 cursor/part writes.
      let payload = vec![0x33_u8; 4 * 1024];
      for idx in 0..6_u32 {
        let key = ObjKey::parse(&format!("w1-scrub/item-{idx:02}"))?;
        pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
      }
      for d in &drives {
        d.reset_puts();
      }
      let stop_one = Shutdown::new();
      let h_one = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop_one, idle_cfg.clone())?;
      pool.notify_recovery_sweep();
      sleep(Duration::from_millis(100)).await;
      stop_one.trigger();
      h_one.await??;

      let one_cursor_puts: usize = drives.iter().map(|d| d.cursor_puts.get()).sum();
      let one_part_puts: usize = drives.iter().map(|d| d.part_puts.get()).sum();
      assert_eq!(
        one_cursor_puts, 0,
        "1-page healthy scrub (None -> None) must skip scrub_cursor writes"
      );
      assert_eq!(
        one_part_puts, 0,
        "1-page healthy scrub must skip part writes"
      );

      // Multi-page scrub paused mid-round persists Some(k), then clears Some(k) -> None on resume.
      let pool2 =
        PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
      let stop_mid = Shutdown::new();
      let hit = Rc::new(Cell::new(false));
      *drives[0].stop_on_head.borrow_mut() =
        Some((String::from("item-02"), stop_mid.clone(), Rc::clone(&hit)));
      let paged_cfg = ObjHealLoopCfg {
        scrub_interval: Duration::from_millis(10),
        scrub_batch: 2,
        max_scrub_batch: 2,
        ..ObjHealLoopCfg::default()
      };
      spawn_ec_heal_loop_with_cfg(pool2, &stop_mid, paged_cfg)?.await??;
      *drives[0].stop_on_head.borrow_mut() = None;
      assert!(hit.get(), "mid-round scrub must persist Some(cursor)");
      let mid_cursor_puts: usize = drives.iter().map(|d| d.cursor_puts.get()).sum();
      assert!(mid_cursor_puts > 0);

      for d in &drives {
        d.reset_puts();
      }
      let pool3 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
      let stop_done = Shutdown::new();
      let h_done = spawn_ec_heal_loop_with_cfg(pool3, &stop_done, idle_cfg)?;
      sleep(Duration::from_millis(120)).await;
      stop_done.trigger();
      h_done.await??;

      let clear_cursor_puts = drives[0].cursor_puts.get();
      assert_eq!(
        clear_cursor_puts, 1,
        "Some(k) -> None must persist exactly once to clear scrub_cursor, then stay zero while idle"
      );
      Ok(())
    }))
  }
}
