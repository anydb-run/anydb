//! Per-core `!Send` LSM engine with group-commit WAL, backpressure, CAS Manifest, and replay.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  marker::PhantomData,
  mem,
  rc::Rc,
};

use anydb_cache_hybrid::HybridCache;
use anydb_kv_format::{
  DataBlock, EntryKind, FOOTER_LEN, Manifest, SstFilterRef, SstFooter, SstIndexRef, SstMeta, WalOp,
  WalRecord, try_encode_manifest,
};
use anydb_spi_cache::{BlockCache, BlockKey, BlockKind, CacheHint, CacheStat};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{Epoch, ShardId};
use hio_cache::CacheStats;
use hio_trait::FsExtDriver;

use crate::{
  config::{AsyncLossWindow, DurabilityMode, LsmCfg},
  error::{LsmErr, LsmResult},
  gate::AsyncGate,
  group::{WaitQueue, validate_wal_ops, wake_all},
  group_commit::{
    CommitTsGuard, FlushBusyGuard, ImmLayer, InFlightFlush, Inner, LsmState, WalIoGuard,
    run_group_commit_leader, submit_sync_write, wait_bp_signal, wait_wal_io_idle,
  },
  keys::{ObjBlockLoader, map_obj_err, parse_key, wal_key},
  persist::{build_wal_segments, load_manifest, publish_manifest_cas, write_sst_once},
  replay::{MemTable, ReplayOut, replay_wal_cursor, replay_wal_paginated},
};

/// Single-threaded SlateDB-style LSM engine backed by object storage and hybrid block cache.
pub struct LsmEngine<O, D, C = HybridCache<O, D>> {
  pub(crate) inner: Rc<Inner<O, C>>,
  _marker: PhantomData<D>,
}

impl<O, D, C> Clone for LsmEngine<O, D, C> {
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
      _marker: PhantomData,
    }
  }
}

impl<O: ObjStore, D: FsExtDriver> LsmEngine<O, D, HybridCache<O, D>> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays WAL via cursor.
  pub async fn open(cfg: LsmCfg, obj: O, cache: HybridCache<O, D>) -> LsmResult<Self> {
    Self::open_with_cache(cfg, obj, cache).await
  }

  /// Opens the engine using bounded cursor-paginated WAL listing to detect missing gaps.
  pub async fn open_paginated(cfg: LsmCfg, obj: O, cache: HybridCache<O, D>) -> LsmResult<Self> {
    Self::open_paginated_with_cache(cfg, obj, cache).await
  }

  /// Returns a snapshot of hybrid cache hit and object fetch counters.
  #[inline]
  pub fn cache_stats(&self) -> CacheStats {
    self.inner.cache.stats()
  }
}

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays WAL via cursor.
  pub async fn open_with_cache(cfg: LsmCfg, obj: O, cache: C) -> LsmResult<Self> {
    cfg.validate()?;
    obj
      .fence_epoch(&cfg.scope, cfg.epoch)
      .await
      .map_err(map_obj_err)?;
    let (manifest, manifest_obj_ver) = load_manifest(&obj, cfg.shard_id, cfg.epoch).await?;
    let replayed = replay_wal_cursor(&obj, cfg.shard_id, manifest.wal_flushed_seq).await?;
    Ok(Self::from_parts(
      cfg,
      obj,
      cache,
      manifest,
      manifest_obj_ver,
      replayed,
    ))
  }

  /// Opens the engine using bounded cursor-paginated WAL listing to detect missing gaps.
  pub async fn open_paginated_with_cache(cfg: LsmCfg, obj: O, cache: C) -> LsmResult<Self> {
    cfg.validate()?;
    obj
      .fence_epoch(&cfg.scope, cfg.epoch)
      .await
      .map_err(map_obj_err)?;
    let (manifest, manifest_obj_ver) = load_manifest(&obj, cfg.shard_id, cfg.epoch).await?;
    let replayed = replay_wal_paginated(&obj, cfg.shard_id, manifest.wal_flushed_seq).await?;
    Ok(Self::from_parts(
      cfg,
      obj,
      cache,
      manifest,
      manifest_obj_ver,
      replayed,
    ))
  }

  fn from_parts(
    cfg: LsmCfg,
    obj: O,
    cache: C,
    manifest: Manifest,
    manifest_obj_ver: Option<u64>,
    replayed: ReplayOut,
  ) -> Self {
    let durable_wal_seq = replayed.last_seq.max(manifest.wal_flushed_seq);
    let next_seq = durable_wal_seq.saturating_add(1);
    let active_max_seq = if replayed.active.is_empty() {
      0
    } else {
      replayed.last_seq
    };
    Self {
      inner: Rc::new(Inner {
        cfg,
        obj,
        cache,
        wal_gate: AsyncGate::new(),
        flush_gate: AsyncGate::new(),
        in_flight_commits: Rc::new(RefCell::new(BTreeMap::new())),
        state: RefCell::new(LsmState {
          active: replayed.active,
          active_byte: replayed.active_byte,
          active_max_seq,
          imm_li: Vec::new(),
          pending_wal: VecDeque::new(),
          pending_wal_bytes: 0,
          sync_queue: VecDeque::new(),
          queued_sync_bytes: 0,
          next_waiter_id: 1,
          in_flight_wal_bytes: 0,
          wal_io_busy: false,
          wal_io_waiters: WaitQueue::new(),
          flush_busy: false,
          leader_active: false,
          leader_waker: None,
          force_flush_now: false,
          bp_waiters: WaitQueue::new(),
          closed: false,
          next_seq,
          durable_wal_seq,
          manifest: Rc::new(manifest),
          manifest_obj_ver,
          in_flight_flush: None,
          wal_seg_cache: VecDeque::new(),
        }),
      }),
      _marker: PhantomData,
    }
  }

  /// Returns the shard identifier owned by this engine.
  #[inline]
  pub fn shard_id(&self) -> u64 {
    self.inner.cfg.shard_id
  }

  /// Returns the authoritative fencing epoch held by this engine.
  #[inline]
  pub fn epoch(&self) -> Epoch {
    self.inner.cfg.epoch
  }

  /// Returns the highest WAL sequence confirmed durable in object storage.
  #[inline]
  pub fn durable_wal_seq(&self) -> u64 {
    self.inner.state.borrow().durable_wal_seq
  }

  /// Returns the next sequence number that will be assigned to a successful write.
  #[inline]
  pub fn next_seq(&self) -> u64 {
    self.inner.state.borrow().next_seq
  }

  /// Returns an observable snapshot of the unpersisted async loss window and queue depth.
  pub fn async_loss_window(&self) -> AsyncLossWindow {
    let st = self.inner.state.borrow();
    AsyncLossWindow {
      unpersisted_records: st.pending_wal.len(),
      unpersisted_bytes: st.pending_wal_bytes,
      acked_seq: st.next_seq.saturating_sub(1),
      durable_seq: st.durable_wal_seq,
      frozen_layers: st.imm_li.len(),
      queued_wal_bytes: st
        .pending_wal_bytes
        .saturating_add(st.queued_sync_bytes)
        .saturating_add(st.in_flight_wal_bytes),
      closed: st.closed,
    }
  }

  /// Returns a snapshot of SPI block cache hit, miss, sizing, and singleflight counters.
  #[inline]
  pub fn cache_stat(&self) -> CacheStat {
    self.inner.cache.stat()
  }

  /// Returns a cloned snapshot of the current committed Manifest.
  pub fn manifest_snapshot(&self) -> Manifest {
    (*self.inner.state.borrow().manifest).clone()
  }

  /// Returns the latest CAS object version of the committed Manifest, if published.
  #[inline]
  pub fn manifest_obj_ver(&self) -> Option<u64> {
    self.inner.state.borrow().manifest_obj_ver
  }

  /// Atomically replaces `input_sst_id_li` with `output_sst_li` in the Manifest via CAS + EpochFence.
  ///
  /// Rejects stale compaction baselines (when any input SST is no longer present in `sst_li`) with
  /// [`LsmErr::ManifestConflict`] and advances `next_sst_id` monotonically past output SST IDs.
  pub async fn publish_compaction(
    &self,
    input_sst_id_li: &[u64],
    output_sst_li: Vec<SstMeta>,
  ) -> LsmResult<u64> {
    if input_sst_id_li.is_empty() {
      return Err(LsmErr::InvalidCfg(Box::from(
        "compaction input_sst_id_li must not be empty",
      )));
    }
    let _flush_guard = self.inner.flush_gate.acquire().await;
    let (candidate, manifest_bytes, expected_obj_ver) = {
      let st = self.inner.state.borrow();
      let cur_ver = st.manifest_obj_ver.unwrap_or(0);
      let input_set: BTreeSet<u64> = input_sst_id_li.iter().copied().collect();
      let mut output_set = BTreeSet::new();
      let mut max_out_id = 0_u64;
      for out in &output_sst_li {
        if !output_set.insert(out.sst_id) {
          return Err(LsmErr::ManifestConflict { version: cur_ver });
        }
        max_out_id = max_out_id.max(out.sst_id);
      }

      let mut sst_li = Vec::with_capacity(
        st.manifest
          .sst_li
          .len()
          .saturating_sub(input_set.len())
          .saturating_add(output_sst_li.len()),
      );
      let mut matched_inputs = 0_usize;
      for m in &st.manifest.sst_li {
        if input_set.contains(&m.sst_id) {
          matched_inputs += 1;
        } else if output_set.contains(&m.sst_id) {
          return Err(LsmErr::ManifestConflict { version: cur_ver });
        } else {
          sst_li.push(m.clone());
        }
      }
      if matched_inputs != input_set.len() {
        return Err(LsmErr::ManifestConflict { version: cur_ver });
      }
      sst_li.extend(output_sst_li);

      let next_sst_id = if max_out_id > 0 {
        st.manifest.next_sst_id.max(max_out_id.saturating_add(1))
      } else {
        st.manifest.next_sst_id
      };
      let candidate = Manifest {
        shard_id: st.manifest.shard_id,
        epoch: self.inner.cfg.epoch.0,
        next_sst_id,
        wal_flushed_seq: st.manifest.wal_flushed_seq,
        low_watermark_seq: st.manifest.low_watermark_seq,
        sst_li,
      };
      let bytes = try_encode_manifest(&candidate)?;
      (candidate, bytes, st.manifest_obj_ver)
    };

    let published_ver = publish_manifest_cas(
      &self.inner.obj,
      &self.inner.cfg,
      candidate.next_sst_id,
      &manifest_bytes,
      expected_obj_ver,
    )
    .await?;

    let mut st = self.inner.state.borrow_mut();
    st.manifest = Rc::new(candidate);
    st.manifest_obj_ver = Some(published_ver);
    Ok(published_ver)
  }

  /// Returns the persisted low-watermark WAL sequence protected from GC.
  #[inline]
  pub fn low_watermark_seq(&self) -> u64 {
    self.inner.state.borrow().manifest.low_watermark_seq
  }

  /// Registers an in-flight commit `(physical_ms, logical)` until the returned guard drops.
  pub fn begin_commit_ts(&self, physical_ms: u64, logical: u32) -> CommitTsGuard {
    let ts = (physical_ms, logical);
    {
      let mut m = self.inner.in_flight_commits.borrow_mut();
      *m.entry(ts).or_insert(0) += 1;
    }
    CommitTsGuard {
      map: Rc::clone(&self.inner.in_flight_commits),
      ts,
    }
  }

  /// Returns the minimum `(physical_ms, logical)` among currently in-flight commits, if any.
  pub fn min_in_flight_commit_ts(&self) -> Option<(u64, u32)> {
    self.inner.in_flight_commits.borrow().keys().next().copied()
  }

  /// Inserts or overwrites one key using the engine's default durability mode.
  pub async fn put(&self, key: Vec<u8>, val: Vec<u8>) -> LsmResult<u64> {
    self.write_batch(vec![WalOp::put(key, val)], None).await
  }

  /// Deletes one key (writes a tombstone) using the engine's default durability mode.
  pub async fn delete(&self, key: Vec<u8>) -> LsmResult<u64> {
    self.write_batch(vec![WalOp::delete(key)], None).await
  }

  /// Applies an atomic mutation batch with group-commit batching and queue backpressure.
  pub async fn write_batch(
    &self,
    op_li: Vec<WalOp>,
    durability: Option<DurabilityMode>,
  ) -> LsmResult<u64> {
    let approx_bytes = validate_wal_ops(&op_li)?;
    self.wait_backpressure(approx_bytes).await?;

    let mode = durability.unwrap_or(self.inner.cfg.durability);
    if mode == DurabilityMode::SyncWal {
      return submit_sync_write(&self.inner, op_li, approx_bytes).await;
    }

    // Wait for any in-flight WAL I/O so AsyncBatch never overtakes an uncommitted SyncWal seq.
    wait_wal_io_idle(&self.inner).await;
    let wake_leader = {
      let mut st = self.inner.state.borrow_mut();
      if st.closed {
        return Err(LsmErr::Closed);
      }
      let seq = st.next_seq;
      let rec = WalRecord::new(seq, op_li)?;
      self.inner.apply_visible(&mut st, rec.op_li(), seq);
      st.pending_wal.push_back((rec, approx_bytes));
      st.pending_wal_bytes = st.pending_wal_bytes.saturating_add(approx_bytes);
      st.next_seq = seq.saturating_add(1);
      if st.pending_wal_bytes >= self.inner.cfg.wal_group_max_bytes {
        st.force_flush_now = true;
        st.leader_waker.take()
      } else {
        None
      }
    };
    if let Some(w) = wake_leader {
      w.wake();
    }
    Ok(self.inner.state.borrow().next_seq.saturating_sub(1))
  }

  /// Persists queued async WAL records without draining them before durable confirmation.
  pub async fn flush_wal(&self) -> LsmResult<Option<u64>> {
    let wake_leader = {
      let mut st = self.inner.state.borrow_mut();
      st.force_flush_now = true;
      st.leader_waker.take()
    };
    if let Some(w) = wake_leader {
      w.wake();
    }
    let _wal_guard = self.inner.wal_gate.acquire().await;
    let (segments, pending_bytes) = {
      let st = self.inner.state.borrow();
      if st.pending_wal.is_empty() {
        return Ok(None);
      }
      let split_at = st.in_flight_flush.as_ref().map(|f| f.flushed_seq);
      (
        build_wal_segments(&st.pending_wal, &[], split_at)?,
        st.pending_wal_bytes,
      )
    };
    let io_guard = WalIoGuard::enter(&self.inner, pending_bytes);
    let mut final_seq = None;
    for (first_seq, last_seq, payload) in segments {
      let key = wal_key(self.inner.cfg.shard_id, first_seq)?;
      self
        .inner
        .obj
        .put(&key, &payload, self.inner.fence_mode())
        .await
        .map_err(map_obj_err)?;
      let mut st = self.inner.state.borrow_mut();
      self.inner.trim_pending(&mut st, last_seq);
      st.durable_wal_seq = st.durable_wal_seq.max(last_seq);
      final_seq = Some(last_seq);
    }
    io_guard.finish();
    Ok(final_seq)
  }

  /// Freezes active memory and atomically publishes SST + Manifest via CAS and EpochFence.
  ///
  /// Frozen layers and WAL records stay intact until Manifest publication succeeds.
  pub async fn flush(&self) -> LsmResult<Option<SstMeta>> {
    let _flush_guard = self.inner.flush_gate.acquire().await;
    let _busy_guard = FlushBusyGuard::enter(&self.inner);

    let inflight = {
      let mut st = self.inner.state.borrow_mut();
      if st.in_flight_flush.is_none() {
        if !st.active.is_empty() {
          let max_seq = st.active_max_seq;
          let table = mem::take(&mut st.active);
          st.active_byte = 0;
          st.active_max_seq = 0;
          st.imm_li.push(ImmLayer { max_seq, table });
        }
        if st.imm_li.is_empty() {
          return Ok(None);
        }
        let layer_cnt = st.imm_li.len();
        let flushed_seq = st
          .imm_li
          .iter()
          .take(layer_cnt)
          .fold(0_u64, |acc, l| acc.max(l.max_seq));
        let gen_id = st.manifest.next_sst_id;
        st.in_flight_flush = Some(InFlightFlush {
          gen_id,
          layer_cnt,
          flushed_seq,
          sst_meta: None,
        });
      }
      match st.in_flight_flush.clone() {
        Some(f) => f,
        None => return Ok(None),
      }
    };

    let meta = match inflight.sst_meta {
      Some(existing) => existing,
      None => {
        let merged = self.merge_frozen_layers(inflight.layer_cnt);
        let built_meta = write_sst_once(
          &self.inner.obj,
          &self.inner.cfg,
          inflight.gen_id,
          merged,
        )
        .await?;
        let mut st = self.inner.state.borrow_mut();
        if let Some(f) = st.in_flight_flush.as_mut() {
          f.sst_meta = Some(built_meta.clone());
        }
        built_meta
      }
    };

    let (candidate, manifest_bytes, expected_obj_ver) = {
      let st = self.inner.state.borrow();
      let mut candidate = (*st.manifest).clone();
      candidate.sst_li.push(meta.clone());
      candidate.next_sst_id = inflight.gen_id.saturating_add(1);
      candidate.wal_flushed_seq = candidate.wal_flushed_seq.max(inflight.flushed_seq);
      candidate.epoch = self.inner.cfg.epoch.0;
      let bytes = try_encode_manifest(&candidate)?;
      (candidate, bytes, st.manifest_obj_ver)
    };

    let published_ver = publish_manifest_cas(
      &self.inner.obj,
      &self.inner.cfg,
      inflight.gen_id,
      &manifest_bytes,
      expected_obj_ver,
    )
    .await?;

    let bp_wakers = {
      let mut st = self.inner.state.borrow_mut();
      st.manifest = Rc::new(candidate);
      st.manifest_obj_ver = Some(published_ver);
      let drain_n = inflight.layer_cnt.min(st.imm_li.len());
      st.imm_li.drain(..drain_n);
      self.inner.trim_pending(&mut st, inflight.flushed_seq);
      st.durable_wal_seq = st.durable_wal_seq.max(inflight.flushed_seq);
      st.in_flight_flush = None;
      st.bp_waiters.take_all()
    };
    wake_all(bp_wakers);
    Ok(Some(meta))
  }

  /// Stops accepting new writes and drains queued sync writes, WAL, and all MemTable layers.
  pub async fn close(&self) -> LsmResult<()> {
    let wakers = {
      let mut st = self.inner.state.borrow_mut();
      st.closed = true;
      st.force_flush_now = true;
      let mut out = st.bp_waiters.take_all();
      if let Some(w) = st.leader_waker.take() {
        out.push(w);
      }
      out
    };
    wake_all(wakers);

    loop {
      let action = {
        let mut st = self.inner.state.borrow_mut();
        if !st.sync_queue.is_empty() && !st.leader_active {
          st.leader_active = true;
          1
        } else if st.leader_active || st.wal_io_busy {
          2
        } else {
          0
        }
      };
      match action {
        1 => run_group_commit_leader(&self.inner).await,
        2 => wait_wal_io_idle(&self.inner).await,
        _ => break,
      }
    }

    let _ = self.flush_wal().await?;
    while self.flush().await?.is_some() {}
    Ok(())
  }

  /// Point read traversing `active -> imm_li -> SST` via Bloom pruning and exact range reads.
  pub async fn get(&self, key: &[u8]) -> LsmResult<Option<Vec<u8>>> {
    let manifest = {
      let st = self.inner.state.borrow();
      if let Some(entry) = st.active.get(key) {
        return Ok(entry.clone());
      }
      for imm in st.imm_li.iter().rev() {
        if let Some(entry) = imm.table.get(key) {
          return Ok(entry.clone());
        }
      }
      Rc::clone(&st.manifest)
    };

    for meta in manifest.sst_li.iter().rev() {
      if key >= meta.min_key.as_slice()
        && key <= meta.max_key.as_slice()
        && let Some(found) = self.get_in_sst(meta, key).await?
      {
        return Ok(found);
      }
    }
    Ok(None)
  }

  async fn wait_backpressure(&self, incoming_bytes: usize) -> LsmResult<()> {
    loop {
      let action = {
        let mut st = self.inner.state.borrow_mut();
        if st.closed {
          return Err(LsmErr::Closed);
        }
        if st.imm_li.len() >= self.inner.cfg.max_imm_layers {
          if !st.flush_busy { 1 } else { 3 }
        } else {
          let queued = st
            .pending_wal_bytes
            .saturating_add(st.queued_sync_bytes)
            .saturating_add(st.in_flight_wal_bytes);
          if queued > 0 && queued.saturating_add(incoming_bytes) > self.inner.cfg.wal_pending_max_bytes
          {
            st.force_flush_now = true;
            let leader_waker = st.leader_waker.take();
            if let Some(w) = leader_waker {
              drop(st);
              w.wake();
              continue;
            }
            if !st.wal_io_busy && !st.leader_active && !st.pending_wal.is_empty() {
              2
            } else {
              3
            }
          } else {
            return Ok(());
          }
        }
      };
      match action {
        1 => {
          let _ = self.flush().await?;
        }
        2 => {
          let _ = self.flush_wal().await?;
        }
        _ => wait_bp_signal(&self.inner).await,
      }
    }
  }

  fn merge_frozen_layers(&self, layer_cnt: usize) -> MemTable {
    let st = self.inner.state.borrow();
    let mut merged = MemTable::new();
    let end = layer_cnt.min(st.imm_li.len());
    for layer in &st.imm_li[..end] {
      for (k, v) in &layer.table {
        merged.insert(k.clone(), v.clone());
      }
    }
    merged
  }

  async fn get_in_sst(&self, meta: &SstMeta, key: &[u8]) -> LsmResult<Option<Option<Vec<u8>>>> {
    let obj_key = parse_key(&meta.obj_key)?;
    let footer = self.fetch_footer(&obj_key, meta).await?;
    let filter_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        footer.filter_off,
        footer.filter_len,
        BlockKind::Filter,
      )
      .await?;
    let filter = SstFilterRef::decode(&filter_raw)?;
    if !filter.may_contain(key) {
      return Ok(None);
    }

    let index_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        footer.index_off,
        footer.index_len,
        BlockKind::Index,
      )
      .await?;
    let index = SstIndexRef::decode_checked(&index_raw)?;
    let Some(entry) = index.find_block(key) else {
      return Ok(None);
    };

    let block_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        entry.handle.off,
        entry.handle.len,
        BlockKind::Data,
      )
      .await?;
    let block = DataBlock::decode(&block_raw)?;
    match block.get(key)? {
      Some((EntryKind::Put, val)) => Ok(Some(Some(val))),
      Some((EntryKind::Delete, _)) => Ok(Some(None)),
      None => Ok(None),
    }
  }

  pub(crate) async fn fetch_footer(&self, obj_key: &ObjKey, meta: &SstMeta) -> LsmResult<SstFooter> {
    if meta.size_byte < FOOTER_LEN as u64 {
      return Err(LsmErr::Obj(Box::from("sst object smaller than footer")));
    }
    let footer_raw = self
      .fetch_block(
        obj_key,
        meta.sst_id,
        meta.size_byte - FOOTER_LEN as u64,
        FOOTER_LEN as u32,
        BlockKind::Meta,
      )
      .await?;
    Ok(SstFooter::decode(&footer_raw)?)
  }

  pub(crate) async fn fetch_block(
    &self,
    obj_key: &ObjKey,
    sst_id: u64,
    block_off: u64,
    block_len: u32,
    kind: BlockKind,
  ) -> LsmResult<C::Block> {
    let key = BlockKey {
      shard: ShardId::new(self.inner.cfg.shard_id),
      sst_id,
      block_off,
      block_len,
      kind,
    };
    let hint = match kind {
      BlockKind::Data => CacheHint::Normal,
      BlockKind::Index | BlockKind::Filter | BlockKind::Meta => CacheHint::MetaHigh,
    };
    let loader = ObjBlockLoader::new(&self.inner.obj, obj_key);
    self
      .inner
      .cache
      .get_or_load(key, &loader, hint)
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))
  }
}
