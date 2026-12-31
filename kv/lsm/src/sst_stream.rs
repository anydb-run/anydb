//! Bounded-chunk streaming L0 SST construction, multi-SST splitting, and `ObjStreamStore::put_stream` upload.

use core::cmp::Ordering;
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use anydb_kv_format::{
  BlockBuilder, ChunkQueue, CodecKind as FormatCodecKind, EntryKind, FilterKeyDomain, FormatErr,
  SstMeta, SstStreamBuilder,
};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, ObjErr, ObjResult, ObjStore, ObjStreamStore,
  PutCond, PutMatch, StreamPutInit,
};
use hio_ctrl::ExpBackoff;
use hio_exec::{sleep, try_now_ns};
use loser_tree::LoserTree;

use crate::{
  config::{LsmCfg, TierStatSnapshot},
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  group_commit::{FlushBusyGuard, InFlightFlush, flush_wal_inner},
  keys::{map_obj_err, parse_key, sst_key_str},
  persist::{prune_wal_spans, wal_replay_seq_for},
  replay::{MemRangeIter, MemTable},
};

type MemKvEntry<'a> = (&'a [u8], Option<&'a [u8]>);
type MemInitItem<'a> = Option<MemKvEntry<'a>>;
type MemSliceCmp = for<'a> fn(&MemKvEntry<'a>, &MemKvEntry<'a>) -> Ordering;

fn cmp_mem_full(a: &MemKvEntry<'_>, b: &MemKvEntry<'_>) -> Ordering {
  a.0.cmp(b.0)
}

fn cmp_mem_prefix(a: &MemKvEntry<'_>, b: &MemKvEntry<'_>) -> Ordering {
  FilterKeyDomain::UserKeyPrefix.cmp_keys(a.0, b.0)
}

type MemTree<'a> = LoserTree<MemKvEntry<'a>, MemSliceCmp>;

struct SstChunkQueue {
  queue: ChunkQueue,
  hasher: ChecksumHasher,
}

impl SstChunkQueue {
  fn new(chunk_byte: usize, alg: ChecksumAlg) -> Self {
    Self {
      queue: ChunkQueue::new(chunk_byte),
      hasher: ChecksumHasher::new(alg),
    }
  }

  fn push_piece(&mut self, piece: Vec<u8>) {
    self.queue.push_piece(piece);
  }

  fn chunk_byte(&self) -> usize {
    self.queue.chunk_byte()
  }

  fn pending_bytes(&self) -> usize {
    self.queue.pending_bytes()
  }

  fn total_bytes(&self) -> u64 {
    self.queue.total_bytes()
  }

  fn pop_chunk(&mut self) -> Option<Vec<u8>> {
    let chunk = self.queue.pop_chunk()?;
    self.hasher.update(&chunk);
    Some(chunk)
  }

  fn finalize_checksum(&self) -> Checksum {
    self.hasher.finalize_clone()
  }
}

/// Builds an empty L0 [`SstStreamBuilder`] matching `cfg` block size, key domain, and codec.
pub(crate) fn new_l0_sst_builder(cfg: &LsmCfg) -> LsmResult<SstStreamBuilder> {
  let mut builder = SstStreamBuilder::new(cfg.block_size_byte)
    .with_level(0)?
    .with_key_domain(cfg.filter_key_domain);
  if let Some(codec) = cfg.l0_compression {
    builder = builder.with_compression(codec);
  }
  Ok(builder)
}

/// Validates that a single entry fits both the block raw ceiling and an empty L0 SST budget.
pub(crate) fn validate_entry_sst_budget(
  empty_builder: &SstStreamBuilder,
  sst_max_bytes: u64,
  key_len: usize,
  kind: EntryKind,
  val_len: usize,
) -> LsmResult<()> {
  BlockBuilder::validate_single_entry(key_len, kind, val_len)?;
  let projected = empty_builder.projected_sst_bytes(key_len, kind, val_len);
  if projected > sst_max_bytes {
    return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
      len: usize::try_from(projected).unwrap_or(usize::MAX),
      limit: usize::try_from(sst_max_bytes).unwrap_or(usize::MAX),
    }));
  }
  Ok(())
}

fn validate_entry_for_stream(
  empty_builder: &SstStreamBuilder,
  sst_max_bytes: u64,
  key_len: usize,
  kind: EntryKind,
  val_len: usize,
) -> ObjResult<()> {
  validate_entry_sst_budget(empty_builder, sst_max_bytes, key_len, kind, val_len).map_err(|err| {
    match err {
      LsmErr::Format(FormatErr::PayloadTooLarge { len, limit }) => {
        ObjErr::PayloadTooLarge { limit, actual: len }
      }
      other => ObjErr::Backend(other.to_string().into()),
    }
  })
}

const MVCC_TRAILER_LEN: usize = 13;
const MVCC_KIND_DATA: u8 = 0x01;
const MVCC_VAL_DELETE: u8 = 0x00;
const MVCC_VAL_DELETE_SOURCED: u8 = 0x02;

#[inline]
fn is_mvcc_logical_tombstone(
  domain: FilterKeyDomain,
  key: &[u8],
  kind: EntryKind,
  val: &[u8],
) -> bool {
  if domain != FilterKeyDomain::UserKeyPrefix || kind != EntryKind::Put {
    return false;
  }
  let Some(user_len) = key.len().checked_sub(MVCC_TRAILER_LEN) else {
    return false;
  };
  if key[user_len + MVCC_TRAILER_LEN - 1] != MVCC_KIND_DATA {
    return false;
  }
  matches!(val, &[MVCC_VAL_DELETE] | &[_, MVCC_VAL_DELETE_SOURCED])
}

#[inline]
fn entry_kind_val(val: Option<&[u8]>) -> (EntryKind, &[u8]) {
  match val {
    Some(bytes) => (EntryKind::Put, bytes),
    None => (EntryKind::Delete, &[][..]),
  }
}

#[inline]
fn worst_case_extra_sst_bytes(key_len: usize, kind: EntryKind, val_len: usize) -> u64 {
  BlockBuilder::single_entry_worst_case_block_bytes(key_len, kind, val_len)
    .saturating_add(key_len as u64)
    .saturating_add(128)
}

/// Returns `true` if `layers` contains at least one entry strictly greater than `after_key`.
pub(crate) fn has_next_kv_after(
  layers: &[Rc<MemTable>],
  domain: FilterKeyDomain,
  after_key: Option<&[u8]>,
) -> bool {
  for layer in layers {
    let mut it = match after_key {
      Some(cut) => layer.range_iter(cut, &[], false),
      None => layer.iter(),
    };
    if let Some((k, _)) = it.next() {
      match after_key {
        Some(cut) if domain.cmp_keys(k, cut) == Ordering::Equal => {
          if it.next().is_some() {
            return true;
          }
        }
        _ => return true,
      }
    }
  }
  false
}

enum MemFeedSrc<'a> {
  Single {
    first: Option<MemKvEntry<'a>>,
    iter: MemRangeIter<'a>,
  },
  Multi {
    iters: Vec<MemRangeIter<'a>>,
    tree: MemTree<'a>,
    last_key: Option<&'a [u8]>,
  },
}

impl<'a> MemFeedSrc<'a> {
  fn new(layers: &'a [Rc<MemTable>], domain: FilterKeyDomain, after_key: Option<&'a [u8]>) -> Self {
    if layers.len() == 1 {
      let mut iter = match after_key {
        Some(cut) => layers[0].range_iter(cut, &[], false),
        None => layers[0].iter(),
      };
      let mut first = iter.next();
      if let (Some(cut), Some((k, _))) = (after_key, first)
        && domain.cmp_keys(k, cut) == Ordering::Equal
      {
        first = iter.next();
      }
      Self::Single { first, iter }
    } else {
      let mut iters: Vec<MemRangeIter<'_>> = Vec::with_capacity(layers.len());
      let mut init_items: Vec<MemInitItem<'_>> = Vec::with_capacity(layers.len());
      for layer in layers.iter().rev() {
        let mut it = match after_key {
          Some(cut) => layer.range_iter(cut, &[], false),
          None => layer.iter(),
        };
        let mut first = it.next();
        if let (Some(cut), Some((k, _))) = (after_key, first)
          && domain.cmp_keys(k, cut) == Ordering::Equal
        {
          first = it.next();
        }
        init_items.push(first);
        iters.push(it);
      }
      let cmp_fn: MemSliceCmp = match domain {
        FilterKeyDomain::FullKey => cmp_mem_full as MemSliceCmp,
        FilterKeyDomain::UserKeyPrefix => cmp_mem_prefix as MemSliceCmp,
      };
      Self::Multi {
        iters,
        tree: LoserTree::new(init_items, cmp_fn),
        last_key: None,
      }
    }
  }

  fn next_kv(&mut self) -> Option<MemKvEntry<'a>> {
    match self {
      Self::Single { first, iter } => first.take().or_else(|| iter.next()),
      Self::Multi {
        iters,
        tree,
        last_key,
      } => {
        while let Some((_, (top_key, top_val))) = {
          let next_item = tree.peek_winner().and_then(|(idx, _)| iters[idx].next());
          tree.replace_winner(next_item)
        } {
          if *last_key == Some(top_key) {
            continue;
          }
          *last_key = Some(top_key);
          return Some((top_key, top_val));
        }
        None
      }
    }
  }
}

struct SstDoneMeta {
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
  tombstone_cnt: u64,
}

struct MemSstFeeder<'a> {
  src: MemFeedSrc<'a>,
  domain: FilterKeyDomain,
  sst_max_bytes: u64,
  empty_builder: SstStreamBuilder,
  builder: Option<SstStreamBuilder>,
  chunks: SstChunkQueue,
  tombstone_cnt: u64,
  has_entries: bool,
  cur_user_key: Vec<u8>,
  peeked: Option<MemKvEntry<'a>>,
  pending_queue: VecDeque<MemKvEntry<'a>>,
  done_meta: Option<SstDoneMeta>,
}

impl<'a> MemSstFeeder<'a> {
  fn new(
    cfg: &LsmCfg,
    layers: &'a [Rc<MemTable>],
    after_key: Option<&'a [u8]>,
    chunk_byte: usize,
    alg: ChecksumAlg,
  ) -> LsmResult<Self> {
    let domain = cfg.filter_key_domain;
    let empty_builder = new_l0_sst_builder(cfg)?;
    let builder = new_l0_sst_builder(cfg)?;
    let src = MemFeedSrc::new(layers, domain, after_key);
    Ok(Self {
      src,
      domain,
      sst_max_bytes: cfg.sst_max_bytes,
      empty_builder,
      builder: Some(builder),
      chunks: SstChunkQueue::new(chunk_byte, alg),
      tombstone_cnt: 0,
      has_entries: false,
      cur_user_key: Vec::new(),
      peeked: None,
      pending_queue: VecDeque::new(),
      done_meta: None,
    })
  }

  fn next_entry_for_sst(&mut self) -> ObjResult<Option<MemKvEntry<'a>>> {
    if let Some((k, v)) = self.pending_queue.pop_front() {
      let (kind, val) = entry_kind_val(v);
      if self.has_entries
        && self
          .builder
          .as_ref()
          .is_some_and(|b| b.projected_sst_bytes(k.len(), kind, val.len()) > self.sst_max_bytes)
      {
        self.pending_queue.clear();
        self.peeked = None;
        return Ok(None);
      }
      return Ok(Some((k, v)));
    }

    let Some((k, v)) = self.peeked.take().or_else(|| self.src.next_kv()) else {
      return Ok(None);
    };
    let (kind, val) = entry_kind_val(v);
    validate_entry_for_stream(
      &self.empty_builder,
      self.sst_max_bytes,
      k.len(),
      kind,
      val.len(),
    )?;

    if !self.has_entries {
      if self.domain == FilterKeyDomain::UserKeyPrefix {
        self.cur_user_key.clear();
        self
          .cur_user_key
          .extend_from_slice(FilterKeyDomain::UserKeyPrefix.split_key(k));
      }
      return Ok(Some((k, v)));
    }

    let Some(builder) = self.builder.as_ref() else {
      return Ok(None);
    };
    let base_proj = builder.projected_sst_bytes(k.len(), kind, val.len());
    if base_proj > self.sst_max_bytes {
      return Ok(None);
    }
    if self.domain == FilterKeyDomain::FullKey {
      return Ok(Some((k, v)));
    }

    let uk = FilterKeyDomain::UserKeyPrefix.split_key(k);
    if uk == self.cur_user_key.as_slice() {
      return Ok(Some((k, v)));
    }

    // Keep all versions of `uk` together unless `uk` itself does not fit in the remaining SST budget.
    let mut group_proj = base_proj.saturating_add(512);
    self.pending_queue.push_back((k, v));
    let mut fits = true;
    while let Some((nk, nv)) = self.src.next_kv() {
      let (n_kind, n_val) = entry_kind_val(nv);
      validate_entry_for_stream(
        &self.empty_builder,
        self.sst_max_bytes,
        nk.len(),
        n_kind,
        n_val.len(),
      )?;
      let n_uk = FilterKeyDomain::UserKeyPrefix.split_key(nk);
      if n_uk != uk {
        self.peeked = Some((nk, nv));
        break;
      }
      group_proj =
        group_proj.saturating_add(worst_case_extra_sst_bytes(nk.len(), n_kind, n_val.len()));
      if group_proj > self.sst_max_bytes {
        fits = false;
        break;
      }
      self.pending_queue.push_back((nk, nv));
    }
    if !fits {
      self.pending_queue.clear();
      return Ok(None);
    }
    self.cur_user_key.clear();
    self.cur_user_key.extend_from_slice(uk);
    Ok(self.pending_queue.pop_front())
  }

  fn next_chunk(&mut self) -> ObjResult<Option<Vec<u8>>> {
    while self.chunks.pending_bytes() < self.chunks.chunk_byte() {
      if self.builder.is_none() {
        break;
      }
      if let Some((k, v)) = self.next_entry_for_sst()? {
        let (kind, val) = entry_kind_val(v);
        let Some(builder) = self.builder.as_mut() else {
          break;
        };
        let pre_block = builder
          .cut_if_needed(k.len(), kind, val.len())
          .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
        if let Some(block) = pre_block {
          self.chunks.push_piece(block);
        }
        let block_opt = builder
          .push(k, kind, val)
          .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
        if v.is_none() || is_mvcc_logical_tombstone(self.domain, k, kind, val) {
          self.tombstone_cnt = self.tombstone_cnt.saturating_add(1);
        }
        self.has_entries = true;
        if let Some(block) = block_opt {
          self.chunks.push_piece(block);
        }
      } else if let Some(finished_builder) = self.builder.take() {
        let tail = finished_builder
          .finish()
          .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
        if let Some(last_block) = tail.last_block {
          self.chunks.push_piece(last_block);
        }
        for part in tail.index_partitions {
          self.chunks.push_piece(part);
        }
        self.chunks.push_piece(tail.filter_bytes);
        self.chunks.push_piece(tail.index_bytes);
        self.chunks.push_piece(tail.footer_bytes.to_vec());
        self.done_meta = Some(SstDoneMeta {
          min_key: tail.min_key,
          max_key: tail.max_key,
          entry_cnt: tail.entry_cnt,
          tombstone_cnt: self.tombstone_cnt,
        });
      }
    }
    Ok(self.chunks.pop_chunk())
  }

  fn drain_checksum(mut self) -> ObjResult<(u64, Checksum, SstDoneMeta)> {
    while self.next_chunk()?.is_some() {}
    let sum = self.chunks.finalize_checksum();
    let meta = self
      .done_meta
      .take()
      .ok_or_else(|| ObjErr::Backend(Box::from("empty SST stream missing metadata")))?;
    Ok((self.chunks.total_bytes(), sum, meta))
  }
}

pub(crate) async fn write_next_sst_once<O: ObjStore + ObjStreamStore>(
  obj: &O,
  cfg: &LsmCfg,
  tier_stats: &RefCell<TierStatSnapshot>,
  gen_id: u64,
  layers: &[Rc<MemTable>],
  after_key: Option<&[u8]>,
) -> LsmResult<SstMeta> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let t0 = try_now_ns().unwrap_or(0);
  let obj_key_str = sst_key_str(shard_id, gen_id);
  let obj_key = parse_key(&obj_key_str)?;
  let max_attempts = 5_u32;
  let backoff = ExpBackoff::new(2_000, 128_000, 6);
  let mut final_meta: Option<(SstDoneMeta, u64)> = None;

  for attempt in 0..max_attempts {
    let init = StreamPutInit::new(
      obj_key.clone(),
      PutCond::fence(&*cfg.scope, epoch)
        .with_match(PutMatch::IfAbsent)
        .with_codec(CodecKind::Raw)
        .with_high_entropy_hint(true),
    );
    let feeder = MemSstFeeder::new(cfg, layers, after_key, init.chunk_byte, init.checksum_alg)?;
    let feeder_cell = RefCell::new(Some(feeder));
    let res = obj
      .put_stream(init, || async {
        let mut f = feeder_cell
          .borrow_mut()
          .take()
          .ok_or_else(|| ObjErr::Backend(Box::from("SST stream feeder unavailable")))?;
        let chunk_res = f.next_chunk();
        let _ = feeder_cell.borrow_mut().replace(f);
        chunk_res
      })
      .await;
    match res {
      Ok(_) => {
        let f = feeder_cell
          .into_inner()
          .ok_or_else(|| LsmErr::Obj(Box::from("missing finished SST feeder")))?;
        let (size, _, done) = f.drain_checksum().map_err(map_obj_err)?;
        final_meta = Some((done, size));
        break;
      }
      Err(ObjErr::AlreadyExists) => {
        let f = feeder_cell
          .into_inner()
          .ok_or_else(|| LsmErr::Obj(Box::from("missing SST feeder on AlreadyExists")))?;
        let (total_bytes, sum, done) = f.drain_checksum().map_err(map_obj_err)?;
        let existing = obj.head(&obj_key).await.map_err(map_obj_err)?;
        if existing.epoch > epoch {
          return Err(LsmErr::Fenced {
            expected: existing.epoch,
            actual: epoch,
          });
        }
        if existing.epoch == epoch && existing.size_byte == total_bytes && existing.checksum == sum
        {
          final_meta = Some((done, total_bytes));
          break;
        }
        return Err(LsmErr::ManifestConflict { version: gen_id });
      }
      Err(ObjErr::PayloadTooLarge { limit, actual }) => {
        return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
          len: actual,
          limit,
        }));
      }
      Err(err) if err.is_retryable() && attempt + 1 < max_attempts => {
        sleep(backoff.equal_jitter_delay(attempt)).await;
      }
      Err(err) => return Err(map_obj_err(err)),
    }
  }

  let Some((done, size)) = final_meta else {
    return Err(LsmErr::Obj(Box::from(
      "exhausted SST stream upload retries",
    )));
  };
  let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
  {
    let mut ts = tier_stats.borrow_mut();
    match cfg.l0_compression {
      Some(FormatCodecKind::Raw) => ts.off_write.record(size, elapsed_ns),
      Some(FormatCodecKind::MzstdFrame) => ts.cold_write.record(size, elapsed_ns),
      _ => ts.hot_write.record(size, elapsed_ns),
    }
  }

  let mut meta = SstMeta::new(
    gen_id,
    0,
    (done.min_key, done.max_key),
    size,
    done.entry_cnt,
    cfg.filter_key_domain,
  );
  meta.tombstone_cnt = done.tombstone_cnt;
  Ok(meta)
}

enum NextFlushStep {
  Done,
  ReserveMore,
  Upload {
    gen_id: u64,
    after_key: Option<Vec<u8>>,
  },
}

/// Freezes active memory if needed and atomically flushes L0 layers into one or more bounded SSTs.
pub(crate) async fn flush_l0_inner<O: ObjStore + ObjStreamStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
) -> LsmResult<Option<SstMeta>> {
  let _flush_guard = engine.inner.flush_gate.lock().await;
  let _busy_guard = FlushBusyGuard::enter(&engine.inner);

  let need_initial_reserve = {
    let mut st = engine.inner.state.borrow_mut();
    if st.in_flight_flush.is_some() {
      false
    } else {
      if st.imm_li.is_empty() && !st.active.is_empty() {
        engine.inner.freeze_active(&mut st);
      }
      if st.imm_li.is_empty() {
        return Ok(None);
      }
      let max_cnt = engine.inner.cfg.manifest_limits.max_sst_cnt;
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
  if need_initial_reserve {
    engine.reserve_flush_sst_batch().await?;
  }

  let (layer_cnt, flushed_seq) = {
    let mut st = engine.inner.state.borrow_mut();
    if let Some(f) = st.in_flight_flush.as_ref() {
      (f.layer_cnt, f.flushed_seq)
    } else {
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
        gen_ids: vec![gen_id],
        layer_cnt,
        flushed_seq,
        sst_metas: Vec::new(),
      });
      (layer_cnt, flushed_seq)
    }
  };

  let layers: Vec<Rc<MemTable>> = {
    let st = engine.inner.state.borrow();
    let end = layer_cnt.min(st.imm_li.len());
    st.imm_li[..end]
      .iter()
      .map(|l| Rc::clone(&l.table))
      .collect()
  };

  let domain = engine.inner.cfg.filter_key_domain;
  let max_cnt = engine.inner.cfg.manifest_limits.max_sst_cnt;
  loop {
    let step = {
      let mut st = engine.inner.state.borrow_mut();
      let (done_cnt, next_gen, after_key) = {
        let Some(f) = st.in_flight_flush.as_ref() else {
          return Ok(None);
        };
        (
          f.sst_metas.len(),
          f.gen_ids.get(f.sst_metas.len()).copied(),
          f.sst_metas.last().map(|m| m.max_key.clone()),
        )
      };
      if !has_next_kv_after(&layers, domain, after_key.as_deref()) {
        NextFlushStep::Done
      } else {
        let total_live = st
          .live_sst_ids
          .len()
          .saturating_add(done_cnt)
          .saturating_add(1);
        if total_live > max_cnt {
          return Err(LsmErr::Format(FormatErr::PayloadTooLarge {
            len: total_live,
            limit: max_cnt,
          }));
        }
        if let Some(gen_id) = next_gen {
          NextFlushStep::Upload { gen_id, after_key }
        } else if let Some(gen_id) = st.manifest_head.take_reserved_sst_id() {
          if let Some(f) = st.in_flight_flush.as_mut() {
            f.gen_ids.push(gen_id);
          }
          NextFlushStep::Upload { gen_id, after_key }
        } else {
          NextFlushStep::ReserveMore
        }
      }
    };

    match step {
      NextFlushStep::Done => break,
      NextFlushStep::ReserveMore => {
        engine.reserve_flush_sst_batch().await?;
      }
      NextFlushStep::Upload { gen_id, after_key } => {
        let built_meta = write_next_sst_once(
          &engine.inner.obj,
          &engine.inner.cfg,
          &engine.inner.tier_stats,
          gen_id,
          &layers,
          after_key.as_deref(),
        )
        .await?;
        if let Some(f) = engine.inner.state.borrow_mut().in_flight_flush.as_mut() {
          f.sst_metas.push(built_meta);
        }
      }
    }
  }

  let metas = {
    let st = engine.inner.state.borrow();
    st.in_flight_flush
      .as_ref()
      .map_or_else(Vec::new, |f| f.sst_metas.clone())
  };
  let Some(first_meta) = metas.first().cloned() else {
    let mut st = engine.inner.state.borrow_mut();
    let drain_n = layer_cnt.min(st.imm_li.len());
    st.imm_li.drain(..drain_n);
    st.in_flight_flush = None;
    st.pending_flush_seq = None;
    drop(st);
    engine.inner.bp_notify.notify_waiter_li();
    return Ok(None);
  };

  let need_wal_flush = engine
    .inner
    .state
    .borrow()
    .pending_wal
    .front()
    .is_some_and(|(rec, _)| rec.seq <= flushed_seq);
  if need_wal_flush {
    let _ = flush_wal_inner(&engine.inner).await?;
  }

  let edit = {
    let st = engine.inner.state.borrow();
    let replay = wal_replay_seq_for(&st.wal_spans, flushed_seq);
    st.manifest_head
      .build_flush_edit(engine.inner.cfg.epoch.0, flushed_seq, replay, metas)?
  };
  let _ = engine.commit_version_edit_locked(edit).await?;
  let mut st = engine.inner.state.borrow_mut();
  let drain_n = layer_cnt.min(st.imm_li.len());
  st.imm_li.drain(..drain_n);
  engine.inner.trim_pending(&mut st, flushed_seq);
  prune_wal_spans(&mut st.wal_spans, flushed_seq);
  st.durable_wal_seq = st.durable_wal_seq.max(flushed_seq);
  st.in_flight_flush = None;
  st.pending_flush_seq = None;
  drop(st);
  engine.inner.bp_notify.notify_waiter_li();
  Ok(Some(first_meta))
}
