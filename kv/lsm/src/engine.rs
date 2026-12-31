//! Per-core `!Send` LSM engine with group-commit WAL, backpressure, CAS Manifest, and replay.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  marker::PhantomData,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cache_hybrid::HybridCache;
use anydb_kv_format::{
  FilterKeyDomain, FormatErr, Manifest, ManifestCheckpoint, ShardBackupSpanMeta, SstMeta,
  VersionEdit, WalOp, WalRecord,
};
use anydb_obj_common::RetryingObj;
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
  group::{validate_wal_ops, wait_snapshot_unblocked},
  group_commit::{
    CommitTsGuard, FlushBusyGuard, InFlightFlush, Inner, LsmState, flush_wal_inner,
    spawn_bg_wal_flusher, submit_sync_write, wait_sync_wal_io_idle,
  },
  level_view::{LevelView, LevelViewStats, ManifestHead, validate_edit_against_state},
  persist::{
    prune_obsolete_edits, prune_wal_spans, publish_version_edit, seed_wal_spans, wal_replay_seq_for,
  },
  replay::{ReplayOut, replay_wal},
  sst_domain::{OpenedManifest, build_compaction_edit, open_manifest, verify_compaction_domain},
  sst_stream::write_sst_once,
};

/// Single-threaded SlateDB-style LSM engine backed by object storage and hybrid block cache.
pub struct LsmEngine<O, D, C = HybridCache<D>> {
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

impl<O: ObjStore + 'static, D: FsExtDriver> LsmEngine<O, D, HybridCache<D>> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays WAL segments.
  pub async fn open(cfg: LsmCfg, obj: O, cache: HybridCache<D>) -> LsmResult<Self> {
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
    let opened = open_manifest(&obj, &cfg).await?;
    let replayed = replay_wal(
      &obj,
      cfg.shard_id,
      opened.loaded.manifest.wal_flushed_seq,
      opened.loaded.manifest.wal_replay_start_seq(),
      opened.loaded.manifest.low_watermark_seq,
      cfg.filter_key_domain,
    )
    .await?;
    let engine = Self::from_parts(cfg, obj, cache, opened, replayed);
    if engine.inner.cfg.durability == DurabilityMode::AsyncBatch {
      engine.enable_bg_wal_flusher();
    }
    Ok(engine)
  }

  fn from_parts(
    cfg: LsmCfg,
    obj: RetryingObj<O>,
    cache: C,
    opened: OpenedManifest,
    replayed: ReplayOut,
  ) -> Self {
    let OpenedManifest {
      loaded,
      reserved_start,
    } = opened;
    let manifest = loaded.manifest;
    let durable_wal_seq = replayed.last_seq.max(manifest.wal_flushed_seq);
    let next_seq = durable_wal_seq.saturating_add(1);
    let active_max_seq = if replayed.active.is_empty() {
      0
    } else {
      replayed.last_seq
    };
    let manifest_pub_ver = (manifest.edit_seq > 0 || loaded.ckpt_ver.is_some())
      .then(|| loaded.ckpt_ver.unwrap_or(0).max(manifest.edit_seq));
    let mut live_sst_ids = HashSet::with_capacity(manifest.sst_li.len());
    for meta in &manifest.sst_li {
      live_sst_ids.insert(meta.sst_id);
    }

    let wal_spans = seed_wal_spans(&replayed.wal_spans, manifest.wal_flushed_seq);
    let manifest_head = ManifestHead::from_manifest_with_reservation(&manifest, reserved_start);
    let level_view = Rc::new(LevelView::from_sst_li_with_domain(
      manifest.sst_li,
      cfg.filter_key_domain,
    ));
    let wal_seg_cache = cfg.wal_seg_cache.clone().unwrap_or_default();
    if cfg.wal_seg_cache.is_some() {
      wal_seg_cache.evict_shard(cfg.shard_id);
    }
    Self {
      inner: Rc::new(Inner {
        cfg,
        obj,
        cache,
        wal_gate: Mutex::new(()),
        flush_gate: Mutex::new(()),
        in_flight_commits: Rc::default(),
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
          frozen_wal_segs: VecDeque::new(),
          pending_flush_seq: None,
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
          wal_spans,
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

  /// Returns the ordering used for memory, SSTs and scans.
  pub fn key_domain(&self) -> FilterKeyDomain {
    self.inner.cfg.filter_key_domain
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

  /// Derives a verified shard backup span from this live manifest and retained WAL window.
  ///
  /// Fails closed when `low_watermark_seq` exceeds `wal_replay_start_seq` or when retained
  /// sealed WAL segments in object storage do not continuously cover
  /// `[wal_replay_start_seq, durable_wal_seq]`.
  pub async fn backup_span_meta(&self, now_wall_ms: u64) -> LsmResult<ShardBackupSpanMeta> {
    self.backup_span_meta_inner(now_wall_ms).await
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
    let mut edit = {
      let st = self.inner.state.borrow();
      build_compaction_edit(
        &st.manifest_head,
        &st.live_sst_ids,
        st.in_flight_flush.as_ref().map(|f| f.gen_id),
        st.manifest_pub_ver.unwrap_or(0),
        self.inner.cfg.epoch.0,
        input_sst_id_li,
        output_sst_li,
      )?
    };

    verify_compaction_domain(&self.inner.obj, &self.inner.cfg, &mut edit.add_sst_li).await?;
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
      )?
    };
    self.commit_version_edit_locked(edit).await.map(|_| ckpt)
  }

  /// Releases an active read-view checkpoint so unreferenced SSTs can be reclaimed after grace.
  pub async fn release_checkpoint(&self, checkpoint_id: u64) -> LsmResult<()> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let edit = {
      let st = self.inner.state.borrow();
      if st.closed {
        return Err(LsmErr::Closed);
      }
      if !st
        .manifest_head
        .checkpoints
        .iter()
        .any(|cp| cp.id == checkpoint_id)
      {
        return Ok(());
      }
      let mut edit = st.manifest_head.new_edit(self.inner.cfg.epoch.0)?;
      edit.del_checkpoint_id_li = vec![checkpoint_id];
      edit
    };
    self.commit_version_edit_locked(edit).await.map(|_| ())
  }

  pub(crate) async fn commit_version_edit_locked(&self, edit: VersionEdit) -> LsmResult<u64> {
    let (head_snap, level_view_snap, ckpt_ver, edits_since_ckpt) = {
      let st = self.inner.state.borrow();
      validate_edit_against_state(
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

  /// Registers an in-flight commit until it is released or transferred to a sync write.
  pub fn begin_commit_ts(&self, physical_ms: u64, logical: u32) -> CommitTsGuard {
    CommitTsGuard::register(&self.inner.in_flight_commits, (physical_ms, logical))
  }

  /// Unknown write sets and uncertain durability fence all keys up to the read timestamp.
  pub fn blocks_snapshot(&self, ts: (u64, u32), span: crate::ReadSpan<'_>) -> bool {
    self.inner.in_flight_commits.borrow().blocks(ts, span)
  }

  /// Minimum active or unresolved commit. A single bounded sync segment can be
  /// reconciled by an exact visible retry. Other lost receipts require a fenced reopen.
  pub fn min_in_flight_commit_ts(&self) -> Option<(u64, u32)> {
    self.inner.in_flight_commits.borrow().minimum()
  }

  /// Returns `true` when an unresolved commit lost its exact retry segment or an unregistered
  /// sync write had an unconfirmed outcome, so the only safe recovery is a fenced reopen
  /// replaying WAL and Manifest at a newer epoch.
  #[must_use]
  pub fn needs_fenced_reopen(&self) -> bool {
    self.inner.in_flight_commits.borrow().needs_fenced_reopen()
  }

  /// Evaluates fenced-reopen escalation at an explicit monotonic instant.
  #[must_use]
  pub fn needs_fenced_reopen_at(&self, now: Instant) -> bool {
    self
      .inner
      .in_flight_commits
      .borrow()
      .needs_fenced_reopen_at(now)
  }

  /// Short bounded wait for transient in-flight commits covering `span` to settle.
  pub async fn wait_snapshot_unblocked(
    &self,
    ts: (u64, u32),
    span: crate::ReadSpan<'_>,
    budget: Duration,
  ) -> bool {
    let (map, notify) = (&self.inner.in_flight_commits, &self.inner.bp_notify);
    wait_snapshot_unblocked(map, notify, ts, span, budget).await
  }

  /// Persists queued async WAL records without draining them before durable confirmation.
  pub async fn flush_wal(&self) -> LsmResult<Option<u64>> {
    flush_wal_inner(&self.inner).await
  }

  /// Deletes sealed Manifest VersionEdit objects covered by the latest persisted checkpoint
  /// and not pinned by unexpired read-view checkpoints.
  pub async fn gc_manifest_edits(&self) -> LsmResult<usize> {
    let now_wall_ms = hio_exec::try_wall_clock_ms()
      .map_err(|_| LsmErr::InvalidCfg(Box::from("hio runtime wall clock unavailable")))?;
    self.gc_manifest_edits_at(now_wall_ms).await
  }

  /// Deletes obsolete Manifest VersionEdit objects as of wall-clock `now_wall_ms`.
  pub async fn gc_manifest_edits_at(&self, now_wall_ms: u64) -> LsmResult<usize> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let up_to_seq = {
      let st = self.inner.state.borrow();
      if st.manifest_ckpt_ver.is_none() {
        return Ok(0);
      }
      let ckpt_seq = st
        .manifest_head
        .edit_seq
        .saturating_sub(st.manifest_edits_since_ckpt);
      st.manifest_head
        .checkpoints
        .iter()
        .filter(|cp| now_wall_ms < cp.expire_wall_ms)
        .map(|cp| cp.manifest_seq)
        .min()
        .map_or(ckpt_seq, |pinned_seq| ckpt_seq.min(pinned_seq))
    };
    if up_to_seq == 0 {
      return Ok(0);
    }
    let cfg = &self.inner.cfg;
    prune_obsolete_edits(
      &self.inner.obj,
      cfg.shard_id,
      &cfg.scope,
      cfg.epoch,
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
      st.wal_write_gen = st.wal_write_gen.wrapping_add(1);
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
    if self
      .inner
      .in_flight_commits
      .borrow()
      .has_unregistered_uncertain()
    {
      return Err(LsmErr::Uncertain);
    }
    let approx_bytes = validate_wal_ops(&op_li)?;
    self.wait_backpressure(approx_bytes).await?;

    let mode = durability.unwrap_or(self.inner.cfg.durability);
    if mode == DurabilityMode::SyncWal {
      return submit_sync_write(&self.inner, op_li, approx_bytes, None, Vec::new()).await;
    }

    wait_sync_wal_io_idle(&self.inner).await;

    let (seq, bg_spawn) = {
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
      let bg_spawn = (st.pending_wal_bytes >= self.inner.cfg.wal_group_max_bytes)
        .then(|| self.inner.bg_wal_spawn.get())
        .flatten();
      (seq, bg_spawn)
    };
    if let Some(spawn_fn) = bg_spawn {
      spawn_fn(&self.inner);
    }
    Ok(seq)
  }

  /// Freezes active memory and atomically publishes SST + Manifest via CAS and EpochFence.
  pub async fn flush(&self) -> LsmResult<Option<SstMeta>> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let _busy_guard = FlushBusyGuard::enter(&self.inner);

    let need_reserve = {
      let mut st = self.inner.state.borrow_mut();
      if st.in_flight_flush.is_some() {
        false
      } else {
        if st.imm_li.is_empty() && !st.active.is_empty() {
          self.inner.freeze_active(&mut st);
        }
        if st.imm_li.is_empty() {
          return Ok(None);
        }
        let max_cnt = self.inner.cfg.manifest_limits.max_sst_cnt;
        if st.live_sst_ids.len() >= max_cnt {
          return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
            len: st.live_sst_ids.len().saturating_add(1),
            limit: max_cnt,
          }));
        }
        if st.pending_flush_seq.is_none() {
          let flushed_seq = st.imm_li.iter().fold(0_u64, |acc, l| acc.max(l.max_seq));
          st.pending_flush_seq = Some(flushed_seq);
        }
        !st.manifest_head.has_reserved_sst_id()
      }
    };
    if need_reserve {
      self.reserve_flush_sst_batch().await?;
    }

    let inflight = {
      let mut st = self.inner.state.borrow_mut();
      if st.in_flight_flush.is_none() {
        let flushed_seq = match st.pending_flush_seq {
          Some(seq) => seq,
          None => {
            let seq = st.imm_li.iter().fold(0_u64, |acc, l| acc.max(l.max_seq));
            st.pending_flush_seq = Some(seq);
            seq
          }
        };
        let layer_cnt = st
          .imm_li
          .iter()
          .take_while(|l| l.max_seq <= flushed_seq)
          .count();
        if layer_cnt == 0 {
          st.pending_flush_seq = None;
          return Ok(None);
        }
        let gen_id = st
          .manifest_head
          .take_reserved_sst_id()
          .ok_or_else(|| LsmErr::Obj(Box::from("missing reserved SST ID before flush")))?;
        st.in_flight_flush = Some(InFlightFlush {
          gen_id,
          layer_cnt,
          flushed_seq,
          sst_meta: None,
        });
      }
      let Some(f) = st.in_flight_flush.clone() else {
        return Ok(None);
      };
      f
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
        if let Some(f) = self.inner.state.borrow_mut().in_flight_flush.as_mut() {
          f.sst_meta = Some(built_meta.clone());
        }
        built_meta
      }
    };

    let need_wal_flush = self
      .inner
      .state
      .borrow()
      .pending_wal
      .front()
      .is_some_and(|(rec, _)| rec.seq <= inflight.flushed_seq);
    if need_wal_flush {
      let _ = flush_wal_inner(&self.inner).await?;
    }

    let flushed_seq = inflight.flushed_seq;
    let edit = {
      let st = self.inner.state.borrow();
      let replay = wal_replay_seq_for(&st.wal_spans, flushed_seq);
      st.manifest_head.build_flush_edit(
        self.inner.cfg.epoch.0,
        flushed_seq,
        replay,
        meta.clone(),
      )?
    };
    let _ = self.commit_version_edit_locked(edit).await?;
    let mut st = self.inner.state.borrow_mut();
    let drain_n = inflight.layer_cnt.min(st.imm_li.len());
    st.imm_li.drain(..drain_n);
    self.inner.trim_pending(&mut st, flushed_seq);
    prune_wal_spans(&mut st.wal_spans, flushed_seq);
    st.durable_wal_seq = st.durable_wal_seq.max(flushed_seq);
    st.in_flight_flush = None;
    st.pending_flush_seq = None;
    drop(st);
    self.inner.bp_notify.notify_waiter_li();
    Ok(Some(meta))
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
