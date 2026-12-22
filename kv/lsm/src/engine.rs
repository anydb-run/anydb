//! Per-core `!Send` LSM engine with durable-before-visible SyncWal, CAS Manifest, and cursor replay.

use std::{cell::RefCell, collections::VecDeque, mem, rc::Rc};

use anydb_cache_hybrid::{BlockKey, HybridCache};
use anydb_kv_format::{
  CompressionKind, DataBlock, EntryKind, FOOTER_LEN, FormatErr, Manifest, SstBuilder, SstFilterRef,
  SstFooter, SstIndexRef, SstMeta, WalOp, WalRecord, decode_manifest, encode_wal_batch,
  encode_wal_frame, try_encode_manifest,
};
use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjListPaginated, ObjStore, PutMode};
use hio_cache::{BlockKind, CacheStats};

use crate::{
  config::{DurabilityMode, LsmCfg},
  error::{LsmErr, LsmResult},
  gate::AsyncGate,
  keys::{manifest_cas_key, manifest_key, map_obj_err, parse_key, sst_key_str, wal_key},
  replay::{MemTable, ReplayOut, apply_wal_to_mem, replay_wal_cursor, replay_wal_paginated},
};

struct ImmLayer {
  max_seq: u64,
  table: MemTable,
}

#[derive(Clone)]
struct InFlightFlush {
  gen_id: u64,
  layer_cnt: usize,
  flushed_seq: u64,
  sst_meta: Option<SstMeta>,
}

struct LsmState {
  active: MemTable,
  active_byte: usize,
  active_max_seq: u64,
  imm_li: Vec<ImmLayer>,
  pending_wal: VecDeque<WalRecord>,
  next_seq: u64,
  durable_wal_seq: u64,
  manifest: Manifest,
  manifest_obj_ver: Option<u64>,
  in_flight_flush: Option<InFlightFlush>,
}

struct Inner<O> {
  cfg: LsmCfg,
  obj: O,
  cache: HybridCache<O>,
  wal_gate: AsyncGate,
  flush_gate: AsyncGate,
  state: RefCell<LsmState>,
}

/// Single-threaded SlateDB-style LSM engine backed by object storage and hybrid block cache.
#[derive(Clone)]
pub struct LsmEngine<O> {
  inner: Rc<Inner<O>>,
}

impl<O: ObjStore> LsmEngine<O> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays WAL via cursor.
  pub async fn open(cfg: LsmCfg, obj: O, cache: HybridCache<O>) -> LsmResult<Self> {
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

  fn from_parts(
    cfg: LsmCfg,
    obj: O,
    cache: HybridCache<O>,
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
        state: RefCell::new(LsmState {
          active: replayed.active,
          active_byte: replayed.active_byte,
          active_max_seq,
          imm_li: Vec::new(),
          pending_wal: VecDeque::new(),
          next_seq,
          durable_wal_seq,
          manifest,
          manifest_obj_ver,
          in_flight_flush: None,
        }),
      }),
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

  /// Returns a snapshot of hybrid cache hit and object fetch counters.
  #[inline]
  pub fn cache_stats(&self) -> CacheStats {
    self.inner.cache.stats()
  }

  /// Returns a cloned snapshot of the current committed Manifest.
  pub fn manifest_snapshot(&self) -> Manifest {
    self.inner.state.borrow().manifest.clone()
  }

  /// Inserts or overwrites one key using the engine's default durability mode.
  pub async fn put(&self, key: Vec<u8>, val: Vec<u8>) -> LsmResult<u64> {
    self.write_batch(vec![WalOp::put(key, val)], None).await
  }

  /// Deletes one key (writes a tombstone) using the engine's default durability mode.
  pub async fn delete(&self, key: Vec<u8>) -> LsmResult<u64> {
    self.write_batch(vec![WalOp::delete(key)], None).await
  }

  /// Applies an atomic mutation batch, publishing `SyncWal` writes only after durable ack.
  pub async fn write_batch(
    &self,
    op_li: Vec<WalOp>,
    durability: Option<DurabilityMode>,
  ) -> LsmResult<u64> {
    let mode = durability.unwrap_or(self.inner.cfg.durability);
    let _wal_guard = self.inner.wal_gate.acquire().await;

    let seq = self.inner.state.borrow().next_seq;
    // Validate replay bounds and operation tags before mutating memory or allocating seq.
    let rec = WalRecord::new(seq, op_li)?;

    if mode == DurabilityMode::AsyncBatch {
      let mut st = self.inner.state.borrow_mut();
      self.apply_visible(&mut st, rec.op_li(), seq);
      st.pending_wal.push_back(rec);
      st.next_seq = seq.saturating_add(1);
      return Ok(seq);
    }

    let segments = {
      let st = self.inner.state.borrow();
      let split_at = st.in_flight_flush.as_ref().map(|f| f.flushed_seq);
      build_wal_segments(&st.pending_wal, Some(&rec), split_at)?
    };
    for (first_seq, last_seq, payload) in segments {
      let key = wal_key(self.inner.cfg.shard_id, first_seq)?;
      self
        .inner
        .obj
        .put(&key, &payload, self.fence_mode())
        .await
        .map_err(map_obj_err)?;
      let mut st = self.inner.state.borrow_mut();
      trim_pending_up_to(&mut st.pending_wal, last_seq);
      st.durable_wal_seq = st.durable_wal_seq.max(last_seq);
    }

    let mut st = self.inner.state.borrow_mut();
    trim_pending_up_to(&mut st.pending_wal, seq);
    self.apply_visible(&mut st, rec.op_li(), seq);
    st.next_seq = seq.saturating_add(1);
    st.durable_wal_seq = st.durable_wal_seq.max(seq);
    Ok(seq)
  }

  /// Persists queued async WAL records without draining them before durable confirmation.
  pub async fn flush_wal(&self) -> LsmResult<Option<u64>> {
    let _wal_guard = self.inner.wal_gate.acquire().await;
    let segments = {
      let st = self.inner.state.borrow();
      if st.pending_wal.is_empty() {
        return Ok(None);
      }
      let split_at = st.in_flight_flush.as_ref().map(|f| f.flushed_seq);
      build_wal_segments(&st.pending_wal, None, split_at)?
    };
    let mut final_seq = None;
    for (first_seq, last_seq, payload) in segments {
      let key = wal_key(self.inner.cfg.shard_id, first_seq)?;
      self
        .inner
        .obj
        .put(&key, &payload, self.fence_mode())
        .await
        .map_err(map_obj_err)?;
      let mut st = self.inner.state.borrow_mut();
      trim_pending_up_to(&mut st.pending_wal, last_seq);
      st.durable_wal_seq = st.durable_wal_seq.max(last_seq);
      final_seq = Some(last_seq);
    }
    Ok(final_seq)
  }

  /// Freezes active memory and atomically publishes SST + Manifest via CAS and EpochFence.
  ///
  /// Frozen layers and WAL records stay intact until Manifest publication succeeds.
  pub async fn flush(&self) -> LsmResult<Option<SstMeta>> {
    let _flush_guard = self.inner.flush_gate.acquire().await;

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
          .map(|l| l.max_seq)
          .max()
          .unwrap_or(0);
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
        let built_meta = self.write_sst_once(inflight.gen_id, inflight.layer_cnt).await?;
        let mut st = self.inner.state.borrow_mut();
        if let Some(f) = st.in_flight_flush.as_mut() {
          f.sst_meta = Some(built_meta.clone());
        }
        built_meta
      }
    };

    let (candidate, manifest_bytes, expected_obj_ver) = {
      let st = self.inner.state.borrow();
      let mut candidate = st.manifest.clone();
      candidate.sst_li.push(meta.clone());
      candidate.next_sst_id = inflight.gen_id.saturating_add(1);
      candidate.wal_flushed_seq = candidate.wal_flushed_seq.max(inflight.flushed_seq);
      candidate.epoch = self.inner.cfg.epoch.0;
      let bytes = try_encode_manifest(&candidate)?;
      (candidate, bytes, st.manifest_obj_ver)
    };

    let published_ver = self
      .publish_manifest_cas(inflight.gen_id, &manifest_bytes, expected_obj_ver)
      .await?;

    let mut st = self.inner.state.borrow_mut();
    st.manifest = candidate;
    st.manifest_obj_ver = Some(published_ver);
    let drain_n = inflight.layer_cnt.min(st.imm_li.len());
    st.imm_li.drain(..drain_n);
    trim_pending_up_to(&mut st.pending_wal, inflight.flushed_seq);
    st.durable_wal_seq = st.durable_wal_seq.max(inflight.flushed_seq);
    st.in_flight_flush = None;
    Ok(Some(meta))
  }

  /// Point read traversing `active -> imm_li -> SST` via Bloom pruning and exact range reads.
  pub async fn get(&self, key: &[u8]) -> LsmResult<Option<Vec<u8>>> {
    let sst_li = {
      let st = self.inner.state.borrow();
      if let Some(entry) = st.active.get(key) {
        return Ok(entry.clone());
      }
      for imm in st.imm_li.iter().rev() {
        if let Some(entry) = imm.table.get(key) {
          return Ok(entry.clone());
        }
      }
      let mut overlap: Vec<SstMeta> = st
        .manifest
        .sst_li
        .iter()
        .filter(|m| key >= m.min_key.as_slice() && key <= m.max_key.as_slice())
        .cloned()
        .collect();
      overlap.reverse();
      overlap
    };

    for meta in sst_li {
      if let Some(found) = self.get_in_sst(&meta, key).await? {
        return Ok(found);
      }
    }
    Ok(None)
  }

  /// Bounded forward or reverse scan across `[start, end)` (empty `end` means unbounded).
  pub async fn scan(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let mut merged: MemTable = MemTable::new();
    let sst_li = {
      let st = self.inner.state.borrow();
      merge_mem_range(&mut merged, &st.active, start, end);
      for imm in st.imm_li.iter().rev() {
        merge_mem_range(&mut merged, &imm.table, start, end);
      }
      let mut overlap: Vec<SstMeta> = st
        .manifest
        .sst_li
        .iter()
        .filter(|m| sst_overlaps(m, start, end))
        .cloned()
        .collect();
      overlap.reverse();
      overlap
    };

    for meta in sst_li {
      self.merge_sst_range(&meta, start, end, &mut merged).await?;
    }

    let mut out = Vec::new();
    if reverse {
      for (k, v) in merged.into_iter().rev() {
        if let Some(val) = v {
          out.push((k, val));
          if out.len() >= limit {
            break;
          }
        }
      }
    } else {
      for (k, v) in merged {
        if let Some(val) = v {
          out.push((k, val));
          if out.len() >= limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  fn apply_visible(&self, st: &mut LsmState, op_li: &[WalOp], seq: u64) {
    let mut active_byte = st.active_byte;
    apply_wal_to_mem(&mut st.active, &mut active_byte, op_li);
    st.active_byte = active_byte;
    st.active_max_seq = seq;
    if st.active_byte >= self.inner.cfg.memtable_max_byte {
      let table = mem::take(&mut st.active);
      st.active_byte = 0;
      st.active_max_seq = 0;
      st.imm_li.push(ImmLayer { max_seq: seq, table });
    }
  }

  async fn write_sst_once(&self, gen_id: u64, layer_cnt: usize) -> LsmResult<SstMeta> {
    let merged = {
      let st = self.inner.state.borrow();
      let mut merged = MemTable::new();
      let end = layer_cnt.min(st.imm_li.len());
      for layer in &st.imm_li[..end] {
        for (k, v) in &layer.table {
          merged.insert(k.clone(), v.clone());
        }
      }
      merged
    };
    let mut builder = SstBuilder::new(self.inner.cfg.block_size_byte).with_level(0)?;
    for (k, v) in &merged {
      match v {
        Some(bytes) => builder.push(k, EntryKind::Put, bytes)?,
        None => builder.push(k, EntryKind::Delete, &[])?,
      }
    }
    let built = builder.finish()?;
    let obj_key_str = sst_key_str(self.inner.cfg.shard_id, gen_id);
    let obj_key = parse_key(&obj_key_str)?;

    match self.inner.obj.head(&obj_key).await {
      Ok(existing) => {
        let same_owner = existing.epoch == self.inner.cfg.epoch;
        let same_len = existing.size_byte == built.bytes.len() as u64;
        if same_owner && same_len && existing.checksum.verify(&built.bytes).is_ok() {
          return Ok(SstMeta {
            sst_id: gen_id,
            level: 0,
            obj_key: obj_key_str,
            min_key: built.min_key,
            max_key: built.max_key,
            size_byte: built.bytes.len() as u64,
            entry_cnt: built.entry_cnt,
          });
        }
        if existing.epoch > self.inner.cfg.epoch {
          return Err(LsmErr::Fenced {
            expected: existing.epoch,
            actual: self.inner.cfg.epoch,
          });
        }
        return Err(LsmErr::ManifestConflict { version: gen_id });
      }
      Err(ObjErr::NotFound) => {
        self
          .inner
          .obj
          .put(&obj_key, &built.bytes, self.fence_mode())
          .await
          .map_err(map_obj_err)?;
      }
      Err(e) => return Err(map_obj_err(e)),
    }

    Ok(SstMeta {
      sst_id: gen_id,
      level: 0,
      obj_key: obj_key_str,
      min_key: built.min_key,
      max_key: built.max_key,
      size_byte: built.bytes.len() as u64,
      entry_cnt: built.entry_cnt,
    })
  }

  async fn publish_manifest_cas(
    &self,
    cas_ver: u64,
    manifest_bytes: &[u8],
    expected_obj_ver: Option<u64>,
  ) -> LsmResult<u64> {
    let m_key = manifest_key(self.inner.cfg.shard_id)?;
    match self.inner.obj.head(&m_key).await {
      Ok(remote_meta) => {
        if Some(remote_meta.version) != expected_obj_ver {
          let remote_bytes = self.inner.obj.get(&m_key).await.map_err(map_obj_err)?;
          if remote_bytes == manifest_bytes {
            return Ok(remote_meta.version);
          }
          if remote_meta.epoch > self.inner.cfg.epoch {
            return Err(LsmErr::Fenced {
              expected: remote_meta.epoch,
              actual: self.inner.cfg.epoch,
            });
          }
          return Err(LsmErr::ManifestConflict { version: cas_ver });
        }
      }
      Err(ObjErr::NotFound) => {
        if expected_obj_ver.is_some() {
          return Err(LsmErr::ManifestConflict { version: cas_ver });
        }
      }
      Err(e) => return Err(map_obj_err(e)),
    }

    let cas_key = manifest_cas_key(self.inner.cfg.shard_id, self.inner.cfg.epoch, cas_ver)?;
    match self
      .inner
      .obj
      .put(&cas_key, manifest_bytes, PutMode::IfAbsent)
      .await
    {
      Ok(_) => {}
      Err(ObjErr::AlreadyExists) => {
        let existing = self.inner.obj.get(&cas_key).await.map_err(map_obj_err)?;
        if existing != manifest_bytes {
          return Err(LsmErr::ManifestConflict { version: cas_ver });
        }
      }
      Err(e) => return Err(map_obj_err(e)),
    }

    let published = self
      .inner
      .obj
      .put(&m_key, manifest_bytes, self.fence_mode())
      .await
      .map_err(map_obj_err)?;
    Ok(published.version)
  }

  async fn get_in_sst(&self, meta: &SstMeta, key: &[u8]) -> LsmResult<Option<Option<Vec<u8>>>> {
    let obj_key = parse_key(&meta.obj_key)?;
    let footer = self.fetch_footer(&obj_key, meta).await?;
    let filter_raw = self
      .inner
      .cache
      .fetch_block(
        &obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: footer.filter_off,
          block_len: footer.filter_len,
          block_kind: BlockKind::Filter,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    let filter = SstFilterRef::decode(&filter_raw)?;
    if !filter.may_contain(key) {
      return Ok(None);
    }

    let index_raw = self
      .inner
      .cache
      .fetch_block(
        &obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: footer.index_off,
          block_len: footer.index_len,
          block_kind: BlockKind::Index,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    let index = SstIndexRef::decode_checked(&index_raw)?;
    let Some(entry) = index.find_block(key) else {
      return Ok(None);
    };

    let block_raw = self
      .inner
      .cache
      .fetch_block(
        &obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: entry.handle.off,
          block_len: entry.handle.len,
          block_kind: BlockKind::Data,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    let block = DataBlock::decode(&block_raw)?;
    match block.get(key)? {
      Some((EntryKind::Put, val)) => Ok(Some(Some(val))),
      Some((EntryKind::Delete, _)) => Ok(Some(None)),
      None => Ok(None),
    }
  }

  async fn merge_sst_range(
    &self,
    meta: &SstMeta,
    start: &[u8],
    end: &[u8],
    merged: &mut MemTable,
  ) -> LsmResult<()> {
    let obj_key = parse_key(&meta.obj_key)?;
    let footer = self.fetch_footer(&obj_key, meta).await?;
    let index_raw = self
      .inner
      .cache
      .fetch_block(
        &obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: footer.index_off,
          block_len: footer.index_len,
          block_kind: BlockKind::Index,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    let index = SstIndexRef::decode_checked(&index_raw)?;
    for i in 0..index.len() {
      let Some(entry) = index.get(i) else {
        continue;
      };
      if entry.last_key < start {
        continue;
      }
      if !end.is_empty() && entry.first_key >= end {
        break;
      }
      let block_raw = self
        .inner
        .cache
        .fetch_block(
          &obj_key,
          BlockKey {
            shard_id: self.inner.cfg.shard_id,
            sst_id: meta.sst_id,
            block_off: entry.handle.off,
            block_len: entry.handle.len,
            block_kind: BlockKind::Data,
          },
        )
        .await
        .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
      let block = DataBlock::decode(&block_raw)?;
      for item in block.entry_li()? {
        if !in_range(&item.key, start, end) {
          continue;
        }
        let val = match item.kind {
          EntryKind::Put => Some(item.val),
          EntryKind::Delete => None,
        };
        merged.entry(item.key).or_insert(val);
      }
    }
    Ok(())
  }

  async fn fetch_footer(&self, obj_key: &ObjKey, meta: &SstMeta) -> LsmResult<SstFooter> {
    if meta.size_byte < FOOTER_LEN as u64 {
      return Err(LsmErr::Obj(Box::from("sst object smaller than footer")));
    }
    let footer_raw = self
      .inner
      .cache
      .fetch_block(
        obj_key,
        BlockKey {
          shard_id: self.inner.cfg.shard_id,
          sst_id: meta.sst_id,
          block_off: meta.size_byte - FOOTER_LEN as u64,
          block_len: FOOTER_LEN as u32,
          block_kind: BlockKind::Meta,
        },
      )
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?;
    Ok(SstFooter::decode(&footer_raw)?)
  }

  fn fence_mode(&self) -> PutMode {
    PutMode::Fence {
      scope: self.inner.cfg.scope.clone(),
      epoch: self.inner.cfg.epoch,
    }
  }
}

impl<O: ObjStore + ObjListPaginated> LsmEngine<O> {
  /// Opens the engine using bounded cursor-paginated WAL listing to detect missing gaps.
  pub async fn open_paginated(cfg: LsmCfg, obj: O, cache: HybridCache<O>) -> LsmResult<Self> {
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
}

async fn load_manifest<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  epoch: Epoch,
) -> LsmResult<(Manifest, Option<u64>)> {
  let m_key = manifest_key(shard_id)?;
  match obj.head(&m_key).await {
    Ok(meta) => {
      let raw = obj.get(&m_key).await.map_err(map_obj_err)?;
      let mut manifest = decode_manifest(&raw)?;
      manifest.epoch = epoch.0;
      Ok((manifest, Some(meta.version)))
    }
    Err(ObjErr::NotFound) => Ok((
      Manifest {
        shard_id,
        epoch: epoch.0,
        next_sst_id: 1,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: Vec::new(),
      },
      None,
    )),
    Err(e) => Err(map_obj_err(e)),
  }
}

fn trim_pending_up_to(pending: &mut VecDeque<WalRecord>, seq: u64) {
  while pending.front().is_some_and(|r| r.seq <= seq) {
    let _ = pending.pop_front();
  }
}

fn build_wal_segments(
  pending: &VecDeque<WalRecord>,
  extra: Option<&WalRecord>,
  split_at: Option<u64>,
) -> LsmResult<Vec<(u64, u64, Vec<u8>)>> {
  let mut before = Vec::new();
  let mut after = Vec::new();
  for rec in pending {
    if let Some(boundary) = split_at
      && rec.seq <= boundary
    {
      before.push(rec.clone());
    } else {
      after.push(rec.clone());
    }
  }
  if let Some(rec) = extra {
    if let Some(boundary) = split_at
      && rec.seq <= boundary
    {
      before.push(rec.clone());
    } else {
      after.push(rec.clone());
    }
  }
  let mut out = Vec::with_capacity(2);
  if !before.is_empty() {
    out.push(encode_segment(&before)?);
  }
  if !after.is_empty() {
    out.push(encode_segment(&after)?);
  }
  Ok(out)
}

fn encode_segment(recs: &[WalRecord]) -> LsmResult<(u64, u64, Vec<u8>)> {
  let first_seq = recs.first().map_or(0, |r| r.seq);
  let last_seq = recs.last().map_or(0, |r| r.seq);
  if recs.len() == 1 {
    return Ok((first_seq, last_seq, encode_wal_frame(&recs[0])));
  }
  match encode_wal_batch(recs, CompressionKind::Lz4Frame) {
    Ok(bytes) => Ok((first_seq, last_seq, bytes)),
    Err(FormatErr::PayloadTooLarge { .. }) => {
      let mut out = Vec::new();
      for rec in recs {
        out.extend_from_slice(&encode_wal_frame(rec));
      }
      Ok((first_seq, last_seq, out))
    }
    Err(e) => Err(LsmErr::Format(e)),
  }
}

fn merge_mem_range(dst: &mut MemTable, src: &MemTable, start: &[u8], end: &[u8]) {
  for (k, v) in src {
    if in_range(k, start, end) {
      dst.entry(k.clone()).or_insert_with(|| v.clone());
    }
  }
}

fn in_range(key: &[u8], start: &[u8], end: &[u8]) -> bool {
  key >= start && (end.is_empty() || key < end)
}

fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
