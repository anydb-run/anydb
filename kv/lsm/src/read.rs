//! Point SST reads, 64 KiB tail metadata coalescing, and hinted block loading.

use core::{
  cell::{Cell, RefCell},
  ops::Deref,
};
use std::rc::Rc;

use anydb_kv_format::{
  CodecKind, DataBlock, EntryKind, FOOTER_LEN, SST_TAIL_PREFETCH_BYTES, SstFilterRef, SstFooter,
  SstIndexRef, SstMeta, peek_block_codec, slice_in_window,
};
use anydb_obj_common::RetryingObj;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CachePayload,
  CacheResult, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;
use hio_exec::{try_join_all, try_now_ns};

use crate::{
  config::TierStatSnapshot,
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{ObjBlockLoader, SstReadSession, map_obj_err, sst_obj_key},
};

pub(crate) struct BlockReq {
  pub sst_id: u64,
  pub off: u64,
  pub len: u32,
  pub kind: BlockKind,
}

pub(crate) enum BlockSlice<B> {
  Cached(B),
  Bypass(Vec<u8>),
  BypassPayload(CachePayload),
}

/// Tail-window filter and index payloads cached while loading a cold SST footer.
#[derive(Default)]
pub(crate) struct TailMeta {
  pub(crate) filter: Option<CachePayload>,
  pub(crate) index: Option<CachePayload>,
}

impl<B: Deref<Target = [u8]>> Deref for BlockSlice<B> {
  type Target = [u8];

  fn deref(&self) -> &[u8] {
    match self {
      Self::Cached(block) => block.deref(),
      Self::Bypass(raw) => raw.as_slice(),
      Self::BypassPayload(payload) => payload.as_slice(),
    }
  }
}

pub(crate) fn decode_filter_slice<B: Deref<Target = [u8]>>(
  slice: &BlockSlice<B>,
) -> LsmResult<SstFilterRef<'_>> {
  match slice {
    BlockSlice::Cached(block) => Ok(SstFilterRef::from_verified(block)?),
    BlockSlice::Bypass(raw) => Ok(SstFilterRef::decode(raw)?),
    BlockSlice::BypassPayload(payload) => Ok(SstFilterRef::decode(payload.as_slice())?),
  }
}

pub(crate) fn decode_index_slice<B: Deref<Target = [u8]>>(
  slice: &BlockSlice<B>,
) -> LsmResult<SstIndexRef<'_>> {
  match slice {
    BlockSlice::Cached(block) => Ok(SstIndexRef::from_verified(block)?),
    BlockSlice::Bypass(raw) => Ok(SstIndexRef::decode_checked(raw)?),
    BlockSlice::BypassPayload(payload) => Ok(SstIndexRef::decode_checked(payload.as_slice())?),
  }
}

pub(crate) fn decode_data_slice<B: Deref<Target = [u8]>>(
  slice: &BlockSlice<B>,
) -> LsmResult<DataBlock> {
  match slice {
    // Cached blocks were CRC32C-verified at cache admission.
    BlockSlice::Cached(block) => Ok(DataBlock::from_verified(block)?),
    BlockSlice::Bypass(raw) => Ok(DataBlock::decode(raw)?),
    BlockSlice::BypassPayload(payload) => Ok(DataBlock::decode(payload.as_slice())?),
  }
}

pub(crate) fn record_tier_read(
  tier_stats: &RefCell<TierStatSnapshot>,
  level: u8,
  block_raw: &[u8],
  elapsed_ns: u64,
) {
  let codec = peek_block_codec(block_raw).ok();
  let mut ts = tier_stats.borrow_mut();
  let len = block_raw.len() as u64;
  if codec == Some(CodecKind::Raw) {
    ts.off_read.record(len, elapsed_ns);
  } else if level >= 2 {
    ts.cold_read.record(len, elapsed_ns);
  } else {
    ts.hot_read.record(len, elapsed_ns);
  }
}

/// Returns `true` when `err` is a local cache operational failure on a discardable medium.
///
/// Key-contract, checksum, and origin failures never qualify: they keep their own propagation and
/// recovery rules instead of being retried against the origin.
#[inline]
pub(crate) fn is_local_cache_err(err: &CacheErr) -> bool {
  matches!(
    err,
    CacheErr::Internal(_) | CacheErr::RegionFull | CacheErr::Throttled { .. }
  )
}

/// Returns `true` for cache key or payload contract violations that must never be papered over.
#[inline]
pub(crate) fn is_key_contract_err(err: &CacheErr) -> bool {
  matches!(err, CacheErr::InvalidKey | CacheErr::BlockTooLarge { .. })
}

/// Direct cache lookup that invalidates and degrades discardable local cache failures into misses.
pub(crate) async fn try_get_cached_block<C: BlockCache>(
  cache: &C,
  key: BlockKey,
) -> LsmResult<Option<C::Block>> {
  match cache.get(key).await {
    Ok(block) => Ok(block),
    Err(err) if is_local_cache_err(&err) || matches!(err, CacheErr::CorruptChecksum) => {
      let _ = cache.invalidate(key);
      Ok(None)
    }
    Err(err) => Err(LsmErr::Cache(err.to_string().into())),
  }
}

/// Performs the single bounded direct origin load allowed after a discardable local cache failure.
///
/// Propagates instead of loading when the origin loader already ran, when `raw_err` captured a
/// structured origin/format/fencing error, or when `cache_err` is not a local operational failure.
async fn fallback_origin_load<L: BlockLoader>(
  key: BlockKey,
  loader: &L,
  loaded: bool,
  raw_err: Option<&RefCell<Option<LsmErr>>>,
  cache_err: CacheErr,
) -> LsmResult<CachePayload> {
  if let Some(raw) = raw_err.and_then(|cell| cell.borrow_mut().take()) {
    return Err(raw);
  }
  if loaded || !is_local_cache_err(&cache_err) {
    return Err(LsmErr::Cache(cache_err.to_string().into()));
  }
  match loader.load_payload(key).await {
    Ok(bytes) => Ok(bytes),
    Err(load_err) => {
      if let Some(raw) = raw_err.and_then(|cell| cell.borrow_mut().take()) {
        return Err(raw);
      }
      Err(LsmErr::Cache(load_err.to_string().into()))
    }
  }
}

/// [`ObjBlockLoader`] wrapper recording whether its single origin load was already attempted.
struct TrackedObjBlockLoader<'a, O> {
  inner: ObjBlockLoader<'a, O>,
  loaded: Cell<bool>,
}

impl<O: ObjStore> BlockLoader for TrackedObjBlockLoader<'_, O> {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    self.loaded.set(true);
    self.inner.load_payload(key).await
  }
}

struct TailFooterLoader<'a, O, C> {
  obj: &'a O,
  obj_key: &'a ObjKey,
  session: Option<&'a SstReadSession<'a, O>>,
  shard: ShardId,
  meta: &'a SstMeta,
  footer_off: u64,
  cache: &'a C,
  return_kind: BlockKind,
  loaded: Cell<bool>,
  raw_err: RefCell<Option<LsmErr>>,
  capture_tail: bool,
  captured: RefCell<TailMeta>,
}

impl<O: ObjStore, C: BlockCache> TailFooterLoader<'_, O, C> {
  fn extract_tail_section<'b>(
    &self,
    tail_off: u64,
    tail_bytes: &'b [u8],
    section: (u64, u32, BlockKind),
  ) -> CacheResult<Option<&'b [u8]>> {
    let (sec_off, sec_len, kind) = section;
    let sec_end = sec_off.saturating_add(u64::from(sec_len));
    if sec_len == 0 || sec_len > MAX_BLOCK_BYTE || sec_off < tail_off || sec_end > self.footer_off {
      return Ok(None);
    }
    let Some(slice) = slice_in_window(tail_bytes, tail_off, sec_off, sec_len) else {
      return Ok(None);
    };
    if kind == BlockKind::Filter
      && let Err(fmt_err) = SstFilterRef::decode(slice)
    {
      *self.raw_err.borrow_mut() = Some(LsmErr::Format(fmt_err));
      return Err(CacheErr::CorruptChecksum);
    }
    if kind == BlockKind::Index
      && let Err(fmt_err) = SstIndexRef::decode_checked(slice)
    {
      *self.raw_err.borrow_mut() = Some(LsmErr::Format(fmt_err));
      return Err(CacheErr::CorruptChecksum);
    }
    Ok(Some(slice))
  }

  fn cache_tail_section(
    &self,
    tail_off: u64,
    tail_bytes: &[u8],
    section: (u64, u32, BlockKind),
  ) -> CacheResult<()> {
    let Some(slice) = self.extract_tail_section(tail_off, tail_bytes, section)? else {
      return Ok(());
    };
    self.put_cached_tail_section(section, slice)
  }

  fn put_cached_tail_section(
    &self,
    section: (u64, u32, BlockKind),
    slice: &[u8],
  ) -> CacheResult<()> {
    let (sec_off, sec_len, kind) = section;
    let key = BlockKey {
      shard: self.shard,
      sst_id: self.meta.sst_id,
      block_off: sec_off,
      block_len: sec_len,
      kind,
    };
    match self.cache.put_slice(key, slice, CacheHint::MetaHigh)? {
      AdmitDecision::Admit => {}
      // Admission backpressure only skips caching; callers handle reuse or reload on demand.
      AdmitDecision::Reject | AdmitDecision::Throttled { .. } => {}
    }
    Ok(())
  }

  /// Caches a tail section and hands the same payload to the caller for single-access reuse.
  fn capture_tail_section(
    &self,
    tail_off: u64,
    tail_bytes: &[u8],
    section: (u64, u32, BlockKind),
  ) -> CacheResult<Option<CachePayload>> {
    let Some(slice) = self.extract_tail_section(tail_off, tail_bytes, section)? else {
      return Ok(None);
    };
    self.put_cached_tail_section(section, slice)?;
    Ok(Some(CachePayload::Slice(Rc::<[u8]>::from(slice))))
  }

  async fn load_payload_inner(&self) -> CacheResult<CachePayload> {
    self.loaded.set(true);
    let tail_off = self
      .meta
      .size_byte
      .saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
    let tail_len = u32::try_from(self.meta.size_byte - tail_off).map_err(|_| {
      let err = LsmErr::Obj(Box::from("sst tail window exceeds u32 range"));
      *self.raw_err.borrow_mut() = Some(err);
      CacheErr::InvalidKey
    })?;
    let tail_range = RangeSpec {
      off: tail_off,
      len: tail_len,
    };
    let tail_bytes = match match self.session {
      Some(sess) => sess.range_read(tail_range).await,
      None => self.obj.range_read(self.obj_key, tail_range).await,
    } {
      Ok(bytes) => bytes,
      Err(obj_err) => {
        let err = map_obj_err(obj_err);
        let msg: Box<str> = err.to_string().into();
        *self.raw_err.borrow_mut() = Some(err);
        return Err(CacheErr::OriginUnavailable(msg));
      }
    };
    if tail_bytes.len() != tail_len as usize {
      let err = LsmErr::Obj(Box::from("short SST tail window read"));
      *self.raw_err.borrow_mut() = Some(err);
      return Err(CacheErr::OriginUnavailable(Box::from(
        "short SST tail window read",
      )));
    }

    let footer_slice = &tail_bytes[tail_bytes.len() - FOOTER_LEN..];
    let footer = match SstFooter::decode(footer_slice) {
      Ok(footer) => footer,
      Err(fmt_err) => {
        *self.raw_err.borrow_mut() = Some(LsmErr::Format(fmt_err));
        return Err(CacheErr::CorruptChecksum);
      }
    };

    if self.return_kind == BlockKind::Filter {
      self.cache_tail_section(
        tail_off,
        &tail_bytes,
        (footer.index_off, footer.index_len, BlockKind::Index),
      )?;
      let filter_slice = self
        .extract_tail_section(
          tail_off,
          &tail_bytes,
          (footer.filter_off, footer.filter_len, BlockKind::Filter),
        )?
        .ok_or(CacheErr::CorruptChecksum)?;
      return Ok(CachePayload::Slice(Rc::<[u8]>::from(filter_slice)));
    }
    if self.return_kind == BlockKind::Index {
      self.cache_tail_section(
        tail_off,
        &tail_bytes,
        (footer.filter_off, footer.filter_len, BlockKind::Filter),
      )?;
      let index_slice = self
        .extract_tail_section(
          tail_off,
          &tail_bytes,
          (footer.index_off, footer.index_len, BlockKind::Index),
        )?
        .ok_or(CacheErr::CorruptChecksum)?;
      return Ok(CachePayload::Slice(Rc::<[u8]>::from(index_slice)));
    }

    if self.capture_tail {
      let filter = self.capture_tail_section(
        tail_off,
        &tail_bytes,
        (footer.filter_off, footer.filter_len, BlockKind::Filter),
      )?;
      let index = self.capture_tail_section(
        tail_off,
        &tail_bytes,
        (footer.index_off, footer.index_len, BlockKind::Index),
      )?;
      *self.captured.borrow_mut() = TailMeta { filter, index };
    } else {
      self.cache_tail_section(
        tail_off,
        &tail_bytes,
        (footer.filter_off, footer.filter_len, BlockKind::Filter),
      )?;
      self.cache_tail_section(
        tail_off,
        &tail_bytes,
        (footer.index_off, footer.index_len, BlockKind::Index),
      )?;
    }
    Ok(CachePayload::Slice(Rc::<[u8]>::from(footer_slice)))
  }
}

impl<O: ObjStore, C: BlockCache> BlockLoader for TailFooterLoader<'_, O, C> {
  async fn load_payload(&self, _key: BlockKey) -> CacheResult<CachePayload> {
    self.load_payload_inner().await
  }
}

const L0_PROBE_CONCURRENCY: usize = 16;

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Point read traversing `active -> imm_li -> L0(newest..oldest) -> L1 -> L2 -> ...`.
  pub async fn get(&self, key: &[u8]) -> LsmResult<Option<Vec<u8>>> {
    let level_view = {
      let st = self.inner.state.borrow();
      if let Some(entry) = st.active.get(key) {
        return Ok(entry.map(<[u8]>::to_vec));
      }
      for layer in st.imm_li.iter().rev() {
        if let Some(entry) = layer.table.get(key) {
          return Ok(entry.map(<[u8]>::to_vec));
        }
      }
      Rc::clone(&st.level_view)
    };
    let mut cands = Vec::new();
    let l0_cnt = level_view.point_candidates(key, &mut cands);
    let (l0_cands, sorted_cands) = cands.split_at(l0_cnt);
    if let Some(val_opt) = self.get_in_l0_cands(l0_cands, key).await? {
      return Ok(val_opt);
    }
    for &meta in sorted_cands {
      if let Some(val_opt) = self.get_in_sst(meta, key).await? {
        return Ok(val_opt);
      }
    }
    Ok(None)
  }

  async fn get_in_l0_cands(
    &self,
    l0_cands: &[&SstMeta],
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    if let [only] = l0_cands {
      return self.get_in_sst(only, key).await;
    }
    for wave in l0_cands.chunks(L0_PROBE_CONCURRENCY) {
      if let Some(val_opt) = self.probe_l0_wave(wave, key).await? {
        return Ok(Some(val_opt));
      }
    }
    Ok(None)
  }

  async fn probe_l0_wave(
    &self,
    wave: &[&SstMeta],
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    type L0Val = Option<Vec<u8>>;
    type L0Slot = Option<LsmResult<Option<L0Val>>>;
    type L0Outcome = LsmResult<L0Val>;
    type L0Winner = Rc<RefCell<Option<L0Outcome>>>;
    let slots: Rc<RefCell<Vec<L0Slot>>> = Rc::new(RefCell::new(vec![None; wave.len()]));
    let winner: L0Winner = Rc::new(RefCell::new(None));
    let futs = wave.iter().enumerate().map(|(idx, &meta)| {
      let (slots, winner) = (Rc::clone(&slots), Rc::clone(&winner));
      async move {
        let res = self.get_in_sst(meta, key).await;
        let mut table = slots.borrow_mut();
        table[idx] = Some(res);
        for slot in table.iter_mut() {
          match slot {
            None => return Ok(()),
            Some(Ok(None)) => {}
            Some(Ok(Some(_))) | Some(Err(_)) => {
              let decided = match slot.take() {
                Some(Ok(Some(val_opt))) => Ok(val_opt),
                Some(Err(err)) => Err(err),
                _ => return Ok(()),
              };
              *winner.borrow_mut() = Some(decided);
              return Err(());
            }
          }
        }
        Ok(())
      }
    });
    match try_join_all(futs).await {
      Ok(_) => Ok(None),
      Err(()) => winner.borrow_mut().take().transpose(),
    }
  }

  pub(crate) async fn get_in_sst(
    &self,
    meta: &SstMeta,
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    let obj_key = sst_obj_key(self.inner.cfg.shard_id, meta)?;
    let sess = SstReadSession::new(&self.inner.obj, &obj_key);
    let (footer, _tail_meta) = self
      .fetch_footer_inner(&obj_key, meta, Some(&sess), false)
      .await?;
    let filter_raw = self
      .fetch_block_in_session(
        &obj_key,
        meta.sst_id,
        (footer.filter_off, footer.filter_len, BlockKind::Filter),
        Some(&sess),
      )
      .await?;
    let filter = decode_filter_slice(&filter_raw)?;
    if !filter.may_contain(key) {
      return Ok(None);
    }

    let index_raw = self
      .fetch_block_in_session(
        &obj_key,
        meta.sst_id,
        (footer.index_off, footer.index_len, BlockKind::Index),
        Some(&sess),
      )
      .await?;
    let domain = self.inner.cfg.filter_key_domain;
    let top_index = decode_index_slice(&index_raw)?;
    let Some(mut handle) = top_index.find_handle_with_cmp(key, |a, b| domain.cmp_keys(a, b))?
    else {
      return Ok(None);
    };
    if top_index.is_partitioned() {
      let part_raw = self
        .fetch_block_in_session(
          &obj_key,
          meta.sst_id,
          (handle.off, handle.len, BlockKind::Index),
          Some(&sess),
        )
        .await?;
      let part_index = decode_index_slice(&part_raw)?;
      let Some(leaf_handle) = part_index.find_handle_with_cmp(key, |a, b| domain.cmp_keys(a, b))?
      else {
        return Ok(None);
      };
      handle = leaf_handle;
    }

    let t0 = try_now_ns().unwrap_or(0);
    let block_raw = self
      .fetch_block_in_session(
        &obj_key,
        meta.sst_id,
        (handle.off, handle.len, BlockKind::Data),
        Some(&sess),
      )
      .await?;
    let block = decode_data_slice(&block_raw)?;
    let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
    record_tier_read(&self.inner.tier_stats, meta.level, &block_raw, elapsed_ns);
    match block.get_with_cmp(key, |a, b| domain.cmp_keys(a, b))? {
      Some((EntryKind::Put, val)) => Ok(Some(Some(val))),
      Some((EntryKind::Delete, _)) => Ok(Some(None)),
      None => Ok(None),
    }
  }

  /// Decodes the SST footer, coalescing concurrent cold tail misses and populating filter + index.
  pub(crate) async fn fetch_footer(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
  ) -> LsmResult<(SstFooter, TailMeta)> {
    self.fetch_footer_inner(obj_key, meta, None, true).await
  }

  async fn fetch_footer_inner(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
    capture_tail: bool,
  ) -> LsmResult<(SstFooter, TailMeta)> {
    if meta.size_byte < FOOTER_LEN as u64 {
      return Err(LsmErr::Obj(Box::from("sst object smaller than footer")));
    }
    let shard = ShardId::new(self.inner.cfg.shard_id);
    let footer_off = meta.size_byte - FOOTER_LEN as u64;
    let footer_key = BlockKey {
      shard,
      sst_id: meta.sst_id,
      block_off: footer_off,
      block_len: FOOTER_LEN as u32,
      kind: BlockKind::Meta,
    };
    let loader = TailFooterLoader {
      obj: &self.inner.obj,
      obj_key,
      session,
      shard,
      meta,
      footer_off,
      cache: &self.inner.cache,
      return_kind: BlockKind::Meta,
      loaded: Cell::new(false),
      raw_err: RefCell::new(None),
      capture_tail,
      captured: RefCell::new(TailMeta::default()),
    };
    let block = match self
      .inner
      .cache
      .get_or_load(footer_key, &loader, CacheHint::MetaHigh)
      .await
    {
      Ok(block) => BlockSlice::Cached(block),
      Err(cache_err) => {
        let bytes = fallback_origin_load(
          footer_key,
          &loader,
          loader.loaded.get(),
          Some(&loader.raw_err),
          cache_err,
        )
        .await?;
        BlockSlice::BypassPayload(bytes)
      }
    };
    let footer = SstFooter::decode(&block)?;
    if !loader.loaded.get() {
      self
        .coalesce_evicted_tail_meta(obj_key, shard, meta, (footer_off, &footer), session)
        .await?;
    }
    let tail_meta = loader.captured.into_inner();
    Ok((footer, tail_meta))
  }

  async fn coalesce_evicted_tail_meta(
    &self,
    obj_key: &ObjKey,
    shard: ShardId,
    meta: &SstMeta,
    footer: (u64, &SstFooter),
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
  ) -> LsmResult<()> {
    let (footer_off, footer) = footer;
    let tail_off = meta
      .size_byte
      .saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
    let filter_in_tail = footer.filter_len > 0
      && footer.filter_len <= MAX_BLOCK_BYTE
      && footer.filter_off >= tail_off
      && footer
        .filter_off
        .saturating_add(u64::from(footer.filter_len))
        <= footer_off;
    let index_in_tail = footer.index_len > 0
      && footer.index_len <= MAX_BLOCK_BYTE
      && footer.index_off >= tail_off
      && footer.index_off.saturating_add(u64::from(footer.index_len)) <= footer_off;
    if !(filter_in_tail && index_in_tail) {
      return Ok(());
    }
    let filter_key = BlockKey {
      shard,
      sst_id: meta.sst_id,
      block_off: footer.filter_off,
      block_len: footer.filter_len,
      kind: BlockKind::Filter,
    };
    let index_key = BlockKey {
      shard,
      sst_id: meta.sst_id,
      block_off: footer.index_off,
      block_len: footer.index_len,
      kind: BlockKind::Index,
    };
    let filter_missing = try_get_cached_block(&self.inner.cache, filter_key)
      .await?
      .is_none();
    let index_missing = try_get_cached_block(&self.inner.cache, index_key)
      .await?
      .is_none();
    if !filter_missing && !index_missing {
      return Ok(());
    }
    let (target_key, return_kind) = if filter_missing {
      (filter_key, BlockKind::Filter)
    } else {
      (index_key, BlockKind::Index)
    };
    let tail_loader = TailFooterLoader {
      obj: &self.inner.obj,
      obj_key,
      session,
      shard,
      meta,
      footer_off,
      cache: &self.inner.cache,
      return_kind,
      loaded: Cell::new(false),
      raw_err: RefCell::new(None),
      capture_tail: false,
      captured: RefCell::new(TailMeta::default()),
    };
    if let Err(cache_err) = self
      .inner
      .cache
      .get_or_load(target_key, &tail_loader, CacheHint::MetaHigh)
      .await
    {
      fallback_origin_load(
        target_key,
        &tail_loader,
        tail_loader.loaded.get(),
        Some(&tail_loader.raw_err),
        cache_err,
      )
      .await?;
    }
    Ok(())
  }

  async fn fetch_block_in_session(
    &self,
    obj_key: &ObjKey,
    sst_id: u64,
    loc: (u64, u32, BlockKind),
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
  ) -> LsmResult<BlockSlice<C::Block>> {
    let (block_off, block_len, kind) = loc;
    let hint = match kind {
      BlockKind::Data => CacheHint::Normal,
      BlockKind::Index | BlockKind::Filter | BlockKind::Meta => CacheHint::MetaHigh,
    };
    self
      .fetch_block_with_hint_session(
        obj_key,
        BlockReq {
          sst_id,
          off: block_off,
          len: block_len,
          kind,
        },
        hint,
        session,
      )
      .await
  }

  pub(crate) async fn fetch_block_with_hint(
    &self,
    obj_key: &ObjKey,
    req: BlockReq,
    hint: CacheHint,
  ) -> LsmResult<BlockSlice<C::Block>> {
    self
      .fetch_block_with_hint_session(obj_key, req, hint, None)
      .await
  }

  async fn fetch_block_with_hint_session(
    &self,
    obj_key: &ObjKey,
    req: BlockReq,
    hint: CacheHint,
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
  ) -> LsmResult<BlockSlice<C::Block>> {
    if req.len == 0 {
      return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
    }
    if req.len > MAX_BLOCK_BYTE {
      let range = RangeSpec {
        off: req.off,
        len: req.len,
      };
      let bytes = match session {
        Some(sess) => sess.range_read(range).await,
        None => self.inner.obj.range_read(obj_key, range).await,
      }
      .map_err(map_obj_err)?;
      if bytes.len() != req.len as usize {
        return Err(LsmErr::Obj(Box::from("short SST bypass block read")));
      }
      return Ok(BlockSlice::Bypass(bytes));
    }
    let key = BlockKey {
      shard: ShardId::new(self.inner.cfg.shard_id),
      sst_id: req.sst_id,
      block_off: req.off,
      block_len: req.len,
      kind: req.kind,
    };
    let raw_err: RefCell<Option<LsmErr>> = RefCell::new(None);
    let loader = TrackedObjBlockLoader {
      inner: ObjBlockLoader::with_session_err(&self.inner.obj, obj_key, session, Some(&raw_err)),
      loaded: Cell::new(false),
    };
    match self.inner.cache.get_or_load(key, &loader, hint).await {
      Ok(block) => Ok(BlockSlice::Cached(block)),
      Err(cache_err) => {
        let bytes =
          fallback_origin_load(key, &loader, loader.loaded.get(), Some(&raw_err), cache_err)
            .await?;
        Ok(BlockSlice::BypassPayload(bytes))
      }
    }
  }
}
