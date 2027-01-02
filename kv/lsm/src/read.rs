//! Point SST reads, 64 KiB tail metadata coalescing, and hinted block loading.

use core::{
  cell::{Cell, RefCell},
  ops::{Deref, Range},
};
use std::rc::Rc;

use anydb_kv_format::{
  CodecKind, DataBlock, EntryKind, SstFilterRef, SstIndexRef, SstMeta, peek_block_codec,
};
use anydb_obj_common::RetryingObj;
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CachePayload, CacheResult,
  MAX_BLOCK_BYTE,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;
use hio_exec::{try_join_all, try_now_ns};

use crate::{
  config::TierStatSnapshot,
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{ObjBlockLoader, SstReadSession, map_obj_err, sst_obj_key},
  point_cands::PointCands,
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
      cache
        .invalidate(key)
        .map_err(|inv_err| LsmErr::Cache(inv_err.to_string().into()))?;
      Ok(None)
    }
    Err(err) => Err(LsmErr::Cache(err.to_string().into())),
  }
}

/// Performs the single bounded direct origin load allowed after a discardable local cache failure.
///
/// Propagates instead of loading when the origin loader already ran, when `raw_err` captured a
/// structured origin/format/fencing error, or when `cache_err` is not a local operational failure.
pub(crate) async fn fallback_origin_load<L: BlockLoader>(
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
    let (l0_cnt, cands) = level_view.point_candidates(key);
    if l0_cnt > 0
      && let Some(val_opt) = self.get_in_l0_cands(&cands, l0_cnt, key).await?
    {
      return Ok(val_opt);
    }
    for idx in l0_cnt..cands.len() {
      if let Some(meta) = cands.get(idx)
        && let Some(val_opt) = self.get_in_sst(meta, key).await?
      {
        return Ok(val_opt);
      }
    }
    Ok(None)
  }

  async fn get_in_l0_cands(
    &self,
    cands: &PointCands<'_>,
    l0_cnt: usize,
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    if l0_cnt == 1
      && let Some(only) = cands.get(0)
    {
      return self.get_in_sst(only, key).await;
    }
    let mut start = 0_usize;
    while start < l0_cnt {
      let end = (start + L0_PROBE_CONCURRENCY).min(l0_cnt);
      if let Some(val_opt) = self.probe_l0_wave(cands, start..end, key).await? {
        return Ok(Some(val_opt));
      }
      start = end;
    }
    Ok(None)
  }

  async fn probe_l0_wave(
    &self,
    cands: &PointCands<'_>,
    range: Range<usize>,
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    type L0Val = Option<Vec<u8>>;
    type L0Slot = Option<LsmResult<Option<L0Val>>>;
    type L0Outcome = LsmResult<L0Val>;
    type L0Winner = Rc<RefCell<Option<L0Outcome>>>;
    let wave_len = range.len();
    let slots: Rc<RefCell<Vec<L0Slot>>> = Rc::new(RefCell::new(vec![None; wave_len]));
    let winner: L0Winner = Rc::new(RefCell::new(None));
    let futs = range.enumerate().filter_map(|(slot_idx, cand_idx)| {
      let meta = cands.get(cand_idx)?;
      let (slots, winner) = (Rc::clone(&slots), Rc::clone(&winner));
      Some(async move {
        let res = self.get_in_sst(meta, key).await;
        let mut table = slots.borrow_mut();
        table[slot_idx] = Some(res);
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
      })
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
    let (footer, mut tail_meta) = self
      .fetch_footer_inner(&obj_key, meta, Some(&sess), Some(key))
      .await?;
    let filter_raw = match tail_meta.filter.take() {
      Some(slice) => slice,
      None => {
        self
          .fetch_block_in_session(
            &obj_key,
            meta.sst_id,
            (footer.filter_off, footer.filter_len, BlockKind::Filter),
            Some(&sess),
          )
          .await?
      }
    };
    let filter = decode_filter_slice(&filter_raw)?;
    if !filter.may_contain(key) {
      return Ok(None);
    }

    let index_raw = match tail_meta.index.take() {
      Some(slice) => slice,
      None => {
        self
          .fetch_block_in_session(
            &obj_key,
            meta.sst_id,
            (footer.index_off, footer.index_len, BlockKind::Index),
            Some(&sess),
          )
          .await?
      }
    };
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
