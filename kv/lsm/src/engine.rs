//! Per-core `!Send` LSM engine with group-commit WAL, backpressure, CAS Manifest, and replay.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  marker::PhantomData,
  mem,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::HybridCache;
use anydb_kv_format::{Manifest, ManifestCheckpoint, SstMeta, VersionEdit, WalOp, WalRecord};
use anydb_spi_cache::{BlockCache, CacheStat};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::Epoch;
use hio_cache::CacheStats;
use hio_sync::{Mutex, Notify};
use hio_trait::FsExtDriver;
use ihash::{HashSet, HashSetExt};

use crate::{
  config::{AsyncLossWindow, DurabilityMode, LsmCfg, TierStatSnapshot},
  error::{LsmErr, LsmResult},
  group::validate_wal_ops,
  group_commit::{
    CommitTsGuard, FlushBusyGuard, ImmLayer, InFlightFlush, Inner, LsmState, flush_wal_inner,
    run_group_commit_leader, spawn_bg_wal_flusher, submit_sync_write, wait_bp_signal,
    wait_sync_wal_io_idle, wait_wal_io_idle,
  },
  keys::map_obj_err,
  level_view::{LevelView, LevelViewStats, ManifestHead, validate_edit_against_state},
  persist::{
    LoadedManifest, load_manifest, persist_open_epoch_if_needed, prune_obsolete_edits,
    publish_version_edit,
  },
  replay::{MemTable, ReplayOut, replay_wal},
  retrying_obj::RetryingObj,
  sst_stream::write_sst_once,
};

/// Single-threaded SlateDB-style LSM engine backed by object storage and hybrid block cache.
pub struct LsmEngine<O, D, C = HybridCache<O, D>> {
  pub(crate) inner: Rc<Inner<RetryingObj<O>, C>>,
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

impl<O: ObjStore + 'static, D: FsExtDriver> LsmEngine<O, D, HybridCache<O, D>> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays WAL segments.
  pub async fn open(cfg: LsmCfg, obj: O, cache: HybridCache<O, D>) -> LsmResult<Self> {
    Self::open_with_cache(cfg, obj, cache).await
  }

  /// Returns a snapshot of hybrid cache hit and object fetch counters.
  #[inline]
  pub fn cache_stats(&self) -> CacheStats {
    self.inner.cache.stats()
  }
}

impl<O: ObjStore + 'static, D, C: BlockCache + 'static> LsmEngine<O, D, C> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays WAL segments.
  pub async fn open_with_cache(cfg: LsmCfg, obj: O, cache: C) -> LsmResult<Self> {
    cfg.validate()?;
    let obj = RetryingObj::new(obj);
    obj
      .fence_epoch(&cfg.scope, cfg.epoch)
      .await
      .map_err(map_obj_err)?;
    let mut loaded = load_manifest(&obj, &cfg).await?;
    persist_open_epoch_if_needed(&obj, &cfg, &mut loaded).await?;
    let replayed = replay_wal(
      &obj,
      cfg.shard_id,
      loaded.manifest.wal_flushed_seq,
      cfg.filter_key_domain,
    )
    .await?;
    let engine = Self::from_parts(cfg, obj, cache, loaded, replayed);
    if engine.inner.cfg.durability == DurabilityMode::AsyncBatch {
      engine.enable_bg_wal_flusher();
    }
    Ok(engine)
  }

  fn from_parts(
    cfg: LsmCfg,
    obj: RetryingObj<O>,
    cache: C,
    loaded: LoadedManifest,
    replayed: ReplayOut,
  ) -> Self {
    let manifest = loaded.manifest;
    let durable_wal_seq = replayed.last_seq.max(manifest.wal_flushed_seq);
    let next_seq = durable_wal_seq.saturating_add(1);
    let active_max_seq = if replayed.active.is_empty() {
      0
    } else {
      replayed.last_seq
    };
    let manifest_pub_ver = if manifest.edit_seq > 0 || loaded.ckpt_ver.is_some() {
      Some(loaded.ckpt_ver.unwrap_or(0).max(manifest.edit_seq))
    } else {
      None
    };
    let mut live_sst_ids = HashSet::with_capacity(manifest.sst_li.len());
    for meta in &manifest.sst_li {
      live_sst_ids.insert(meta.sst_id);
    }

    let manifest_head = ManifestHead::from_manifest(&manifest);
    let level_view = Rc::new(LevelView::from_sst_li_with_domain(
      manifest.sst_li,
      cfg.filter_key_domain,
    ));
    let wal_seg_cache = cfg.wal_seg_cache.clone().unwrap_or_default();
    Self {
      inner: Rc::new(Inner {
        cfg,
        obj,
        cache,
        wal_gate: Mutex::new(()),
        flush_gate: Mutex::new(()),
        in_flight_commits: Rc::new(RefCell::new(BTreeMap::new())),
        tier_stats: RefCell::new(TierStatSnapshot::default()),
        wal_io_notify: Notify::new(),
        bp_notify: Notify::new(),
        leader_notify: Notify::new(),
        bg_wal_spawn: Cell::new(None),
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
          sync_wal_io_busy: false,
          flush_busy: false,
          leader_active: false,
          bg_wal_active: false,
          force_flush_now: false,
          closed: false,
          next_seq,
          durable_wal_seq,
          manifest_head,
          level_view,
          live_sst_ids,
          manifest_ckpt_ver: loaded.ckpt_ver,
          manifest_edits_since_ckpt: loaded.edits_since_ckpt,
          manifest_pub_ver,
          in_flight_flush: None,
          bg_wal_handle: None,
          wal_seg_cache,
          wal_write_gen: 0,
          sealed_wal_index: BTreeMap::new(),
          sealed_wal_seeded: false,
        }),
      }),
      _marker: PhantomData,
    }
  }
}

impl<O: ObjStore, D, C> LsmEngine<O, D, C> {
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

  /// Returns diagnostic snapshot of level-view queue depth.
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

  /// Returns a snapshot of tiered compression read/write byte and latency telemetry.
  #[inline]
  pub fn tier_stats(&self) -> TierStatSnapshot {
    *self.inner.tier_stats.borrow()
  }

  /// Returns heap bytes currently allocated by the active Arena MemTable.
  #[inline]
  pub fn active_memtable_bytes(&self) -> usize {
    self.inner.state.borrow().active.memory_bytes()
  }

  /// Returns a cloned snapshot of the current committed Manifest.
  pub fn manifest_snapshot(&self) -> Manifest {
    let st = self.inner.state.borrow();
    st.manifest_head.to_manifest(st.level_view.export_sst_li())
  }

  /// Returns a diagnostic snapshot of level-view COW slice pointers and edit comparisons.
  pub fn level_view_stats(&self) -> LevelViewStats {
    self.inner.state.borrow().level_view.stats()
  }

  /// Returns the latest monotonic published Manifest edit/checkpoint sequence, if persisted.
  #[inline]
  pub fn manifest_obj_ver(&self) -> Option<u64> {
    self.inner.state.borrow().manifest_pub_ver
  }

  /// Atomically replaces `input_sst_id_li` with `output_sst_li` in the Manifest via VersionEdit log.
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
    let _flush_guard = self.inner.flush_gate.lock().await;
    let edit = {
      let st = self.inner.state.borrow();
      let cur_ver = st.manifest_pub_ver.unwrap_or(0);
      let mut input_set = HashSet::with_capacity(input_sst_id_li.len());
      for &id in input_sst_id_li {
        if !st.live_sst_ids.contains(&id) || !input_set.insert(id) {
          return Err(LsmErr::ManifestConflict { version: cur_ver });
        }
      }
      let mut output_set = HashSet::with_capacity(output_sst_li.len());
      let mut max_out_id = 0_u64;
      for out in &output_sst_li {
        if !output_set.insert(out.sst_id)
          || (!input_set.contains(&out.sst_id) && st.live_sst_ids.contains(&out.sst_id))
        {
          return Err(LsmErr::ManifestConflict { version: cur_ver });
        }
        max_out_id = max_out_id.max(out.sst_id);
      }

      let mut edit = st.manifest_head.new_edit(self.inner.cfg.epoch.0);
      edit.next_sst_id = if max_out_id > 0 {
        st.manifest_head
          .next_sst_id
          .max(max_out_id.saturating_add(1))
      } else {
        st.manifest_head.next_sst_id
      };
      edit.add_sst_li = output_sst_li;
      edit.del_sst_id_li = input_sst_id_li.to_vec();
      edit
    };

    self.commit_version_edit_locked(edit).await
  }

  /// Registers a bounded read-view checkpoint pinning live SST IDs until `now_wall_ms + ttl_ms`.
  pub async fn register_checkpoint(
    &self,
    ttl_ms: u64,
    now_wall_ms: u64,
  ) -> LsmResult<ManifestCheckpoint> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let (edit, ckpt) = {
      let st = self.inner.state.borrow();
      if st.closed {
        return Err(LsmErr::Closed);
      }
      st.manifest_head.build_register_checkpoint_edit(
        self.inner.cfg.epoch.0,
        &st.live_sst_ids,
        ttl_ms,
        now_wall_ms,
      )
    };
    let _ = self.commit_version_edit_locked(edit).await?;
    Ok(ckpt)
  }

  /// Releases an active read-view checkpoint so unreferenced SSTs can be reclaimed after grace.
  pub async fn release_checkpoint(&self, checkpoint_id: u64) -> LsmResult<()> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let edit = {
      let st = self.inner.state.borrow();
      if !st
        .manifest_head
        .checkpoints
        .iter()
        .any(|cp| cp.id == checkpoint_id)
      {
        return Ok(());
      }
      let mut edit = st.manifest_head.new_edit(self.inner.cfg.epoch.0);
      edit.del_checkpoint_id_li = vec![checkpoint_id];
      edit
    };
    let _ = self.commit_version_edit_locked(edit).await?;
    Ok(())
  }

  pub(crate) async fn commit_version_edit_locked(&self, edit: VersionEdit) -> LsmResult<u64> {
    let (head_snap, level_view_snap, ckpt_ver, edits_since_ckpt) = {
      let st = self.inner.state.borrow();
      validate_edit_against_state(
        self.inner.cfg.filter_key_domain,
        &st.manifest_head,
        &st.live_sst_ids,
        &edit,
        self.inner.cfg.manifest_limits,
      )?;
      (
        st.manifest_head.clone(),
        Rc::clone(&st.level_view),
        st.manifest_ckpt_ver,
        st.manifest_edits_since_ckpt,
      )
    };
    let (new_ckpt_ver, new_edits_since_ckpt) = publish_version_edit(
      &self.inner.obj,
      &self.inner.cfg,
      head_snap,
      &level_view_snap,
      &edit,
      (ckpt_ver, edits_since_ckpt),
    )
    .await?;
    drop(level_view_snap);

    let mut st = self.inner.state.borrow_mut();
    let LsmState {
      ref mut manifest_head,
      ref mut level_view,
      ref mut live_sst_ids,
      ..
    } = *st;
    validate_edit_against_state(
      self.inner.cfg.filter_key_domain,
      manifest_head,
      live_sst_ids,
      &edit,
      self.inner.cfg.manifest_limits,
    )?;
    for &del_id in &edit.del_sst_id_li {
      live_sst_ids.remove(&del_id);
    }
    let mut max_added = 0_u64;
    for meta in &edit.add_sst_li {
      live_sst_ids.insert(meta.sst_id);
      max_added = max_added.max(meta.sst_id);
    }
    manifest_head.apply_edit_tail(&edit, max_added);
    Rc::make_mut(level_view).apply_edit_owned(edit.add_sst_li, &edit.del_sst_id_li);
    st.manifest_ckpt_ver = new_ckpt_ver;
    st.manifest_edits_since_ckpt = new_edits_since_ckpt;
    let next_ver = st
      .manifest_pub_ver
      .map_or(edit.edit_seq, |v| v.saturating_add(1).max(edit.edit_seq));
    st.manifest_pub_ver = Some(next_ver);
    Ok(next_ver)
  }
}

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Returns a snapshot of SPI block cache hit, miss, sizing, and singleflight counters.
  #[inline]
  pub fn cache_stat(&self) -> CacheStat {
    self.inner.cache.stat()
  }

  /// Returns the persisted low-watermark WAL sequence protected from GC.
  #[inline]
  pub fn low_watermark_seq(&self) -> u64 {
    self.inner.state.borrow().manifest_head.low_watermark_seq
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

  /// Persists queued async WAL records without draining them before durable confirmation.
  pub async fn flush_wal(&self) -> LsmResult<Option<u64>> {
    flush_wal_inner(&self.inner).await
  }

  /// Deletes sealed Manifest VersionEdit objects covered by the latest persisted checkpoint
  /// and not pinned by unexpired read-view checkpoints.
  pub async fn gc_manifest_edits(&self) -> LsmResult<usize> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let now_wall_ms = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let up_to_seq = {
      let st = self.inner.state.borrow();
      if st.manifest_ckpt_ver.is_none() {
        return Ok(0);
      }
      let ckpt_seq = st
        .manifest_head
        .edit_seq
        .saturating_sub(st.manifest_edits_since_ckpt);
      let min_pinned = st
        .manifest_head
        .checkpoints
        .iter()
        .filter(|cp| now_wall_ms < cp.expire_wall_ms)
        .map(|cp| cp.manifest_seq)
        .min();
      match min_pinned {
        Some(pinned_seq) => ckpt_seq.min(pinned_seq),
        None => ckpt_seq,
      }
    };
    if up_to_seq == 0 {
      return Ok(0);
    }
    prune_obsolete_edits(
      &self.inner.obj,
      self.inner.cfg.shard_id,
      &self.inner.cfg.scope,
      self.inner.cfg.epoch,
      up_to_seq,
    )
    .await
  }

  /// Immediately marks this engine closed, aborts any queued background WAL flusher handle,
  /// evicts shard-scoped WAL cache entries, and wakes queued waiters without remote GC I/O.
  pub fn mark_closed(&self) {
    let bg_handle = {
      let mut st = self.inner.state.borrow_mut();
      st.closed = true;
      st.force_flush_now = true;
      st.bg_wal_active = false;
      st.wal_seg_cache.evict_shard(self.inner.cfg.shard_id);
      st.bg_wal_handle.take()
    };
    if let Some(handle) = bg_handle {
      handle.abort();
    }
    self.inner.bp_notify.notify_waiter_li();
    self.inner.leader_notify.notify_waiter_li();
  }

  /// Returns `true` when this engine has been marked closed.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.inner.state.borrow().closed
  }

  /// Returns `true` when a background WAL flusher task handle is currently retained.
  #[inline]
  pub fn has_bg_wal_handle(&self) -> bool {
    self.inner.state.borrow().bg_wal_handle.is_some()
  }
}

impl<O: ObjStore + ObjStreamStore, D, C: BlockCache> LsmEngine<O, D, C> {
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

    wait_sync_wal_io_idle(&self.inner).await;

    let bg_spawn = {
      let mut st = self.inner.state.borrow_mut();
      if st.closed {
        return Err(LsmErr::Closed);
      }
      let seq = st.next_seq;
      let rec = WalRecord::new(seq, op_li)?;
      self.inner.apply_visible(&mut st, rec.op_li(), seq)?;
      st.pending_wal.push_back((rec, approx_bytes));
      st.pending_wal_bytes = st.pending_wal_bytes.saturating_add(approx_bytes);
      st.next_seq = seq.saturating_add(1);
      if st.pending_wal_bytes >= self.inner.cfg.wal_group_max_bytes {
        self.inner.bg_wal_spawn.get()
      } else {
        None
      }
    };
    if let Some(spawn_fn) = bg_spawn {
      spawn_fn(&self.inner);
    }
    Ok(self.inner.state.borrow().next_seq.saturating_sub(1))
  }

  /// Freezes active memory and atomically publishes SST + Manifest via CAS and EpochFence.
  pub async fn flush(&self) -> LsmResult<Option<SstMeta>> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let _busy_guard = FlushBusyGuard::enter(&self.inner);

    let inflight = {
      let mut st = self.inner.state.borrow_mut();
      if st.in_flight_flush.is_none() {
        if !st.active.is_empty() {
          let max_seq = st.active_max_seq;
          let table = Rc::new(mem::replace(
            &mut st.active,
            MemTable::with_domain(self.inner.cfg.filter_key_domain),
          ));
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
        let gen_id = st.manifest_head.next_sst_id;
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
        let layers: Vec<Rc<_>> = {
          let st = self.inner.state.borrow();
          let end = inflight.layer_cnt.min(st.imm_li.len());
          st.imm_li[..end]
            .iter()
            .map(|l| Rc::clone(&l.table))
            .collect()
        };
        let built_meta = write_sst_once(
          &self.inner.obj,
          &self.inner.cfg,
          &self.inner.tier_stats,
          inflight.gen_id,
          &layers,
        )
        .await?;
        let mut st = self.inner.state.borrow_mut();
        if let Some(f) = st.in_flight_flush.as_mut() {
          f.sst_meta = Some(built_meta.clone());
        }
        built_meta
      }
    };

    if self
      .inner
      .state
      .borrow()
      .pending_wal
      .front()
      .is_some_and(|(rec, _)| rec.seq <= inflight.flushed_seq)
    {
      let _ = flush_wal_inner(&self.inner).await?;
    }

    let edit = {
      let st = self.inner.state.borrow();
      let mut edit = st.manifest_head.new_edit(self.inner.cfg.epoch.0);
      edit.next_sst_id = inflight.gen_id.saturating_add(1);
      edit.wal_flushed_seq = st.manifest_head.wal_flushed_seq.max(inflight.flushed_seq);
      edit.add_sst_li = vec![meta.clone()];
      edit
    };
    let _ = self.commit_version_edit_locked(edit).await?;

    {
      let mut st = self.inner.state.borrow_mut();
      let drain_n = inflight.layer_cnt.min(st.imm_li.len());
      st.imm_li.drain(..drain_n);
      self.inner.trim_pending(&mut st, inflight.flushed_seq);
      st.durable_wal_seq = st.durable_wal_seq.max(inflight.flushed_seq);
      st.in_flight_flush = None;
    }
    self.inner.bp_notify.notify_waiter_li();
    Ok(Some(meta))
  }

  /// Stops accepting new writes and drains queued sync writes, WAL, and all MemTable layers.
  pub async fn close(&self) -> LsmResult<()> {
    {
      let mut st = self.inner.state.borrow_mut();
      st.closed = true;
      st.force_flush_now = true;
    }
    self.inner.bp_notify.notify_waiter_li();
    self.inner.leader_notify.notify_waiter_li();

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

    loop {
      let bg_handle = self.inner.state.borrow_mut().bg_wal_handle.take();
      let Some(bg_handle) = bg_handle else {
        break;
      };
      let _ = bg_handle.await;
    }

    while self.flush().await?.is_some() {}
    let _ = self.flush_wal().await?;
    self
      .inner
      .state
      .borrow()
      .wal_seg_cache
      .evict_shard(self.inner.cfg.shard_id);
    Ok(())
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
          if queued > 0
            && queued.saturating_add(incoming_bytes) > self.inner.cfg.wal_pending_max_bytes
          {
            st.force_flush_now = true;
            drop(st);
            self.inner.leader_notify.notify_waiter_li();
            let st = self.inner.state.borrow();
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
}

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Point read traversing `active -> imm_li -> L0(newest..oldest) -> L1 -> L2 -> ...`.
  pub async fn get(&self, key: &[u8]) -> LsmResult<Option<Vec<u8>>> {
    let cands: Vec<SstMeta> = {
      let st = self.inner.state.borrow();
      if let Some(entry) = st.active.get(key) {
        return Ok(entry.map(<[u8]>::to_vec));
      }
      for layer in st.imm_li.iter().rev() {
        if let Some(entry) = layer.table.get(key) {
          return Ok(entry.map(<[u8]>::to_vec));
        }
      }
      let mut refs = Vec::new();
      st.level_view.point_candidates(key, &mut refs);
      refs.into_iter().cloned().collect()
    };
    for meta in &cands {
      if let Some(val_opt) = self.get_in_sst(meta, key).await? {
        return Ok(val_opt);
      }
    }
    Ok(None)
  }
}

impl<O: ObjStore + 'static, D, C: BlockCache + 'static> LsmEngine<O, D, C> {
  /// Enables the lazy single-flight background WAL flusher for `AsyncBatch` workloads.
  ///
  /// When idle or below `wal_group_max_bytes`, no background task or timer remains active.
  pub fn enable_bg_wal_flusher(&self) {
    self.inner.bg_wal_spawn.set(Some(spawn_bg_wal_flusher));
    let should_trigger = {
      let st = self.inner.state.borrow();
      !st.closed && !st.bg_wal_active && st.pending_wal_bytes >= self.inner.cfg.wal_group_max_bytes
    };
    if should_trigger {
      spawn_bg_wal_flusher(&self.inner);
    }
  }
}
