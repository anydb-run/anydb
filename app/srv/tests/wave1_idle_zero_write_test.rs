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
  use anydb_kv_txn::{encode_mvcc_key, encode_mvcc_put_owned, encode_mvcc_val};
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_mock_obj::MemObjStore;
  use anydb_net::Shutdown;
  use anydb_spi_cache::{
    AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult,
    CacheStat,
  };
  use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
  use anydb_spi_compact::{CompactScheduler, GcWatermark};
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
      compact_sched::spawn_shard_compact_loop_with_clock,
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

  type HeldMgr = ShardMgr<TrackKvObj, PlatDriver, PassThroughCache>;

  async fn open_held_mgr(
    obj: &TrackKvObj,
    clock: &Rc<Cell<u64>>,
    shard_id: ShardId,
    with_roster: bool,
  ) -> TestResult<(Rc<HeldMgr>, Epoch)> {
    let mgr: Rc<HeldMgr> = Rc::new(
      ShardMgr::new_with_cache(
        NodeId(1),
        5_000_000,
        obj.clone(),
        PassThroughCache,
        HotCfg::default(),
      )?
      .with_clock_ms(Rc::clone(clock))
      .with_wall_clock_ms(Rc::clone(clock)),
    );
    let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), SimLeaseAuth::new(Rc::clone(clock)));
    let epoch = client.acquire(shard_id).await?.epoch;
    if with_roster {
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
    }
    Ok((mgr, epoch))
  }

  #[test]
  fn wave1_safepoint_idle_zero_read_guard_writes_and_keeps_auth_floor_alive() -> TestResult {
    Runtime::new()?.block_on(Box::pin(async {
      let obj = TrackKvObj::default();
      let clock = Rc::new(Cell::new(1_000_000_u64));
      let shard_id = ShardId(701);
      let (mgr, epoch) = open_held_mgr(&obj, &clock, shard_id, true).await?;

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
      let shard_id = ShardId(702);
      let (mgr, _epoch) = open_held_mgr(&obj, &clock, shard_id, false).await?;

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

  #[test]
  fn wave1_safepoint_reader_pin_retains_dirty_until_floor_advances() -> TestResult {
    Runtime::new()?.block_on(Box::pin(async {
      let obj = TrackKvObj::default();
      let clock = Rc::new(Cell::new(1_000_000_u64));
      let shard_id = ShardId(703);
      let (mgr, epoch) = open_held_mgr(&obj, &clock, shard_id, true).await?;
      let cluster = MockKvCluster::new();
      let kv = cluster.scoped(cluster.register_keyspace("wave1_pin")?);

      let _ = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      let engine = mgr.engine_live(shard_id)?;
      engine
        .put(
          encode_mvcc_key(b"w1-pin", HlcTs::new(clock.get(), 0)),
          encode_mvcc_put_owned(b"val".to_vec(), 0),
        )
        .await?;
      assert!(engine.flush().await?.is_some());

      // Active reader pin clamps proof.floor below dirty_until_ms; dirty_until_ms must survive.
      let guard = mgr.admit_read(shard_id, epoch, HlcTs::new(500_000, 0), clock.get())?;
      clock.set(clock.get() + 60_000);
      let _ = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      clock.set(clock.get() + 640_000);
      let _ = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      assert_eq!(mgr.read_floor(shard_id, epoch)?, HlcTs::new(500_000, 0));

      // Releasing the reader pin must allow floor advancement to resume past dirty_until_ms.
      drop(guard);
      clock.set(clock.get() + 100_000);
      let _ = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      assert_eq!(mgr.read_floor(shard_id, epoch)?, HlcTs::new(1_200_000, 0));
      assert!(authorized_gc_safe_point(&mgr, shard_id, epoch).is_some());

      obj.reset_counts();
      clock.set(clock.get() + 100_000);
      let _ = drive_safepoint_round_with_step(
        &mgr,
        &kv,
        SafepointFloorMode::PureKvFallback,
        clock.get(),
        60_000,
      )
      .await?;
      assert_eq!(obj.guard_puts.get(), 0);
      Ok(())
    }))
  }

  #[test]
  fn wave1_compact_sched_repeats_300s_sweep_after_first_sweep() -> TestResult {
    Runtime::new()?.block_on(Box::pin(async {
      let obj = TrackKvObj::default();
      let clock = Rc::new(Cell::new(100_000_u64));
      let shard_id = ShardId(704);
      let (mgr, _epoch) = open_held_mgr(&obj, &clock, shard_id, false).await?;
      let store = CompactionsStore::new(obj.clone(), scope_for_shard(shard_id))
        .with_shard(shard_id)
        .with_epoch(Epoch(1));
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 1,
          min_manifest_ver: 1,
        })
        .await?;

      let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
      let mut cfg = build_cfg(&matches, FileCfg::default())?;
      cfg.node.compact_poll_ms = 10;
      let sim_now = Rc::new(Cell::new(1_000_000_u64));
      let stop = Shutdown::new();
      let clock_fn = {
        let sim = Rc::clone(&sim_now);
        move || sim.get()
      };
      let handle =
        spawn_shard_compact_loop_with_clock(&cfg, obj.clone(), Rc::clone(&mgr), &stop, clock_fn)?;

      for _ in 0..40 {
        sleep(Duration::from_millis(10)).await;
        if obj.list_pages.get() > 0 {
          break;
        }
      }
      assert!(obj.list_pages.get() > 0, "initial 300s sweep must run");

      obj.reset_counts();
      sim_now.set(1_100_000);
      sleep(Duration::from_millis(60)).await;
      assert_eq!(obj.list_pages.get(), 0);
      assert_eq!(obj.head_acmp_gets.get(), 0);

      sim_now.set(1_300_001);
      for _ in 0..80 {
        sleep(Duration::from_millis(15)).await;
        if obj.list_pages.get() > 0 {
          break;
        }
      }
      assert!(obj.list_pages.get() > 0, "second 300s sweep must run");

      obj.reset_counts();
      sim_now.set(1_600_002);
      for _ in 0..80 {
        sleep(Duration::from_millis(15)).await;
        if obj.list_pages.get() > 0 {
          break;
        }
      }
      stop.trigger();
      let _ = handle.await;
      assert!(
        obj.list_pages.get() > 0,
        "third 300s sweep must stay scheduled after prior 300s sweep"
      );
      Ok(())
    }))
  }
}

#[cfg(feature = "role-obj")]
#[path = "wave1_idle_zero_write_test/obj_idle.rs"]
mod obj_idle;
