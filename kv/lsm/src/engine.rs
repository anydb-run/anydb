//! Per-core `!Send` LSM engine combining `kv/format`, `cache/hybrid`, and `obj/api`.

use std::{cell::RefCell, collections::BTreeMap, mem, rc::Rc};

use anydb_cache_hybrid::{BlockKey, HybridCache};
use anydb_kv_format::{
  DataBlock, EntryKind, FOOTER_LEN, Manifest, SstBuilder, SstFilter, SstFooter, SstIndex, SstMeta,
  WAL_OP_DELETE, WAL_OP_PUT, WalOp, WalRecord, decode_manifest, decode_wal_stream,
  encode_manifest, encode_wal_frame,
};
use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjStore, PutMode};
use hio_cache::{BlockKind, CacheStats};

use crate::{
  config::{DurabilityMode, LsmCfg},
  error::{LsmErr, LsmResult},
};

type MemTable = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

struct LsmState {
  active: MemTable,
  active_byte: usize,
  imm_li: Vec<MemTable>,
  pending_wal: Vec<WalRecord>,
  next_seq: u64,
  manifest: Manifest,
}

struct Inner<O> {
  cfg: LsmCfg,
  obj: O,
  cache: HybridCache<O>,
  state: RefCell<LsmState>,
}

/// Single-threaded SlateDB-style LSM engine backed by object storage and hybrid block cache.
#[derive(Clone)]
pub struct LsmEngine<O> {
  inner: Rc<Inner<O>>,
}

impl<O: ObjStore> LsmEngine<O> {
  /// Fences `cfg.scope` at `cfg.epoch`, loads the latest Manifest, and replays pending WAL frames.
  pub async fn open(cfg: LsmCfg, obj: O, cache: HybridCache<O>) -> LsmResult<Self> {
    cfg.validate()?;
    obj
      .fence_epoch(&cfg.scope, cfg.epoch)
      .await
      .map_err(map_obj_err)?;

    let manifest_key = parse_key(&format!("shard/{}/manifest", cfg.shard_id))?;
    let mut manifest = match obj.get(&manifest_key).await {
      Ok(raw) => decode_manifest(&raw)?,
      Err(ObjErr::NotFound) => Manifest {
        shard_id: cfg.shard_id,
        epoch: cfg.epoch.0,
        next_sst_id: 1,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: Vec::new(),
      },
      Err(e) => return Err(map_obj_err(e)),
    };
    manifest.epoch = cfg.epoch.0;

    let mut active = MemTable::new();
    let mut active_byte = 0_usize;
    let mut next_seq = manifest.wal_flushed_seq.saturating_add(1);

    let wal_prefix = format!("shard/{}/wal/", cfg.shard_id);
    let wal_meta_li = obj
      .list_prefix(&wal_prefix, usize::MAX)
      .await
      .map_err(map_obj_err)?;
    for meta in wal_meta_li {
      let raw = obj.get(&meta.key).await.map_err(map_obj_err)?;
      let recovered = decode_wal_stream(&raw)?;
      for rec in recovered.record_li {
        if rec.seq <= manifest.wal_flushed_seq {
          continue;
        }
        next_seq = next_seq.max(rec.seq.saturating_add(1));
        apply_wal_to_mem(&mut active, &mut active_byte, rec.op_li());
      }
    }

    Ok(Self {
      inner: Rc::new(Inner {
        cfg,
        obj,
        cache,
        state: RefCell::new(LsmState {
          active,
          active_byte,
          imm_li: Vec::new(),
          pending_wal: Vec::new(),
          next_seq,
          manifest,
        }),
      }),
    })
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

  /// Returns a snapshot of hybrid cache hit and object fetch counters.
  #[inline]
  pub fn cache_stats(&self) -> CacheStats {
    self.inner.cache.stats()
  }

  /// Returns a cloned snapshot of the current Manifest.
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

  /// Applies an atomic mutation batch with optional per-call durability override.
  pub async fn write_batch(
    &self,
    op_li: Vec<WalOp>,
    durability: Option<DurabilityMode>,
  ) -> LsmResult<u64> {
    let mode = durability.unwrap_or(self.inner.cfg.durability);
    let rec = {
      let mut st = self.inner.state.borrow_mut();
      let seq = st.next_seq;
      let rec = WalRecord::new(seq, op_li)?;
      st.next_seq = st.next_seq.saturating_add(1);
      let mut active_byte = st.active_byte;
      apply_wal_to_mem(&mut st.active, &mut active_byte, rec.op_li());
      st.active_byte = active_byte;
      if st.active_byte >= self.inner.cfg.memtable_max_byte {
        let frozen = mem::take(&mut st.active);
        st.active_byte = 0;
        st.imm_li.push(frozen);
      }
      if mode == DurabilityMode::AsyncBatch {
        st.pending_wal.push(rec);
        return Ok(seq);
      }
      rec
    };

    self.put_wal_frame(&rec).await?;
    Ok(rec.seq)
  }

  /// Persists all queued async WAL records as one fenced WAL object.
  pub async fn flush_wal(&self) -> LsmResult<Option<u64>> {
    let pending = {
      let mut st = self.inner.state.borrow_mut();
      if st.pending_wal.is_empty() {
        return Ok(None);
      }
      mem::take(&mut st.pending_wal)
    };
    let last_seq = pending.last().map_or(0, |r| r.seq);
    let mut payload = Vec::new();
    for rec in &pending {
      payload.extend_from_slice(&encode_wal_frame(rec));
    }
    let key = parse_key(&format!(
      "shard/{}/wal/{last_seq:020}",
      self.inner.cfg.shard_id
    ))?;
    self
      .inner
      .obj
      .put(&key, &payload, self.fence_mode())
      .await
      .map_err(map_obj_err)?;
    Ok(Some(last_seq))
  }

  /// Freezes active memory and flushes all in-memory layers into one fenced SST + Manifest.
  pub async fn flush(&self) -> LsmResult<Option<SstMeta>> {
    let (merged, sst_id, flushed_seq) = {
      let mut st = self.inner.state.borrow_mut();
      if !st.active.is_empty() {
        let frozen = mem::take(&mut st.active);
        st.active_byte = 0;
        st.imm_li.push(frozen);
      }
      if st.imm_li.is_empty() {
        return Ok(None);
      }
      let imm_li = mem::take(&mut st.imm_li);
      st.pending_wal.clear();
      let mut merged = MemTable::new();
      for table in imm_li {
        for (k, v) in table {
          merged.insert(k, v);
        }
      }
      let sst_id = st.manifest.next_sst_id;
      st.manifest.next_sst_id = st.manifest.next_sst_id.saturating_add(1);
      let flushed_seq = st.next_seq.saturating_sub(1);
      (merged, sst_id, flushed_seq)
    };

    let mut builder = SstBuilder::new(self.inner.cfg.block_size_byte);
    for (k, v) in &merged {
      match v {
        Some(bytes) => builder.push(k, EntryKind::Put, bytes)?,
        None => builder.push(k, EntryKind::Delete, &[])?,
      }
    }
    let built = builder.finish()?;
    let obj_key_str = format!("shard/{}/sst/{sst_id:020}", self.inner.cfg.shard_id);
    let obj_key = parse_key(&obj_key_str)?;
    self
      .inner
      .obj
      .put(&obj_key, &built.bytes, self.fence_mode())
      .await
      .map_err(map_obj_err)?;

    let meta = SstMeta {
      sst_id,
      level: 0,
      obj_key: obj_key_str,
      min_key: built.min_key,
      max_key: built.max_key,
      size_byte: built.bytes.len() as u64,
      entry_cnt: built.entry_cnt,
    };

    let manifest_bytes = {
      let mut st = self.inner.state.borrow_mut();
      st.manifest.sst_li.push(meta.clone());
      st.manifest.wal_flushed_seq = st.manifest.wal_flushed_seq.max(flushed_seq);
      st.manifest.epoch = self.inner.cfg.epoch.0;
      encode_manifest(&st.manifest)
    };
    let manifest_key = parse_key(&format!("shard/{}/manifest", self.inner.cfg.shard_id))?;
    self
      .inner
      .obj
      .put(&manifest_key, &manifest_bytes, self.fence_mode())
      .await
      .map_err(map_obj_err)?;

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
        if let Some(entry) = imm.get(key) {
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
        merge_mem_range(&mut merged, imm, start, end);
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
    let filter = SstFilter::decode(&filter_raw)?;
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
    let index = SstIndex::decode_checked(&index_raw)?;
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
    let index = SstIndex::decode_checked(&index_raw)?;
    for entry in &index.entry_li {
      if entry.last_key.as_slice() < start {
        continue;
      }
      if !end.is_empty() && entry.first_key.as_slice() >= end {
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

  async fn put_wal_frame(&self, rec: &WalRecord) -> LsmResult<()> {
    let raw = encode_wal_frame(rec);
    let key = parse_key(&format!(
      "shard/{}/wal/{:020}",
      self.inner.cfg.shard_id, rec.seq
    ))?;
    self
      .inner
      .obj
      .put(&key, &raw, self.fence_mode())
      .await
      .map_err(map_obj_err)?;
    Ok(())
  }

  fn fence_mode(&self) -> PutMode {
    PutMode::Fence {
      scope: self.inner.cfg.scope.clone(),
      epoch: self.inner.cfg.epoch,
    }
  }
}

fn apply_wal_to_mem(mem: &mut MemTable, byte_acc: &mut usize, op_li: &[WalOp]) {
  for op in op_li {
    if op.kind == WAL_OP_PUT {
      *byte_acc = byte_acc.saturating_add(op.key.len() + op.val.len());
      mem.insert(op.key.clone(), Some(op.val.clone()));
    } else if op.kind == WAL_OP_DELETE {
      *byte_acc = byte_acc.saturating_add(op.key.len());
      mem.insert(op.key.clone(), None);
    }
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

fn parse_key(raw: &str) -> LsmResult<ObjKey> {
  ObjKey::parse(raw).map_err(|e| LsmErr::Obj(e.to_string().into()))
}

fn map_obj_err(err: ObjErr) -> LsmErr {
  match err {
    ObjErr::StaleEpoch { expected, actual } => LsmErr::Fenced { expected, actual },
    other => LsmErr::Obj(other.to_string().into()),
  }
}
