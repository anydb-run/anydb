//! Range coalescing and bounded multi-block prefetch helpers for SST streaming scans.

use core::{
  cell::{Cell, RefCell},
  cmp::Reverse,
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_format::{
  BlockHandle, SstFilterRef, SstIndexRef, coalesce_sorted_handles, peek_block_codec,
};
use anydb_obj_common::RetryingObj;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CachePayload,
  CacheResult, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;
use ihash::{HashSet, HashSetExt};

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::map_obj_err,
  read::{BlockSlice, is_key_contract_err, is_local_cache_err, try_get_cached_block},
};

/// Maximum byte gap between adjacent uncached SST blocks still merged into one `range_read`.
pub(super) const DEFAULT_COALESCE_GAP_BYTES: u64 = 4 * 1024;
/// Maximum byte span for a single coalesced `range_read` buffer on one reactor core.
pub(super) const MAX_COALESCE_RANGE_BYTES: u32 = 1024 * 1024;
/// Default initial lookahead window (blocks) for large sequential coalesced reads.
pub(super) const DEFAULT_COALESCE_LOOKAHEAD_BLOCKS: usize = 16;
/// Maximum adaptive lookahead window (blocks) reached under sustained sequential hits.
pub(super) const MAX_COALESCE_LOOKAHEAD_BLOCKS: usize = 32;

/// One requested byte span tagged with its caller index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CoalesceInput {
  pub(super) orig_idx: usize,
  pub(super) off: u64,
  pub(super) len: u32,
}

/// One caller span mapped back inside a merged [`CoalescedRange`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoalescedSlice {
  pub(super) orig_idx: usize,
  pub(super) rel_off: usize,
  pub(super) len: usize,
}

/// Merged contiguous object-store read spanning one or more caller blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoalescedRange {
  pub(super) off: u64,
  pub(super) len: u32,
  pub(super) slices: Vec<CoalescedSlice>,
}

fn build_coalesced_range(grp_start: u64, grp_end: u64, items: &[CoalesceInput]) -> CoalescedRange {
  let span = grp_end.saturating_sub(grp_start);
  let len = u32::try_from(span).unwrap_or(u32::MAX);
  let mut slices = Vec::with_capacity(items.len());
  for &item in items {
    let Ok(rel_off) = usize::try_from(item.off.saturating_sub(grp_start)) else {
      continue;
    };
    slices.push(CoalescedSlice {
      orig_idx: item.orig_idx,
      rel_off,
      len: item.len as usize,
    });
  }
  CoalescedRange {
    off: grp_start,
    len,
    slices,
  }
}

/// Sorts input spans and reuses shared handle coalescing, mapping merged spans back
/// to caller slices.
fn coalesce_inputs(
  inputs: &[CoalesceInput],
  max_gap_bytes: u64,
  max_range_bytes: u32,
) -> Vec<CoalescedRange> {
  let mut sorted: Vec<CoalesceInput> = inputs.iter().copied().filter(|x| x.len > 0).collect();
  if sorted.is_empty() {
    return Vec::new();
  }
  sorted.sort_by_key(|x| (x.off, Reverse(x.len), x.orig_idx));
  let handles: Vec<BlockHandle> = sorted
    .iter()
    .map(|item| BlockHandle {
      off: item.off,
      len: item.len,
    })
    .collect();
  coalesce_sorted_handles(&handles, max_gap_bytes, u64::from(max_range_bytes))
    .into_iter()
    .map(|span| {
      build_coalesced_range(
        span.off,
        span.off.saturating_add(u64::from(span.len)),
        &sorted[span.start_idx..span.end_idx],
      )
    })
    .collect()
}

#[inline]
fn block_key(shard: ShardId, sst_id: u64, handle: BlockHandle, kind: BlockKind) -> BlockKey {
  BlockKey {
    shard,
    sst_id,
    block_off: handle.off,
    block_len: handle.len,
    kind,
  }
}

fn validate_sliced_block(kind: BlockKind, bytes: &[u8]) -> LsmResult<()> {
  match kind {
    BlockKind::Filter => {
      SstFilterRef::decode(bytes).map(|_| ())?;
    }
    BlockKind::Index => {
      SstIndexRef::decode_checked(bytes).map(|_| ())?;
    }
    BlockKind::Data | BlockKind::Meta => {}
  }
  Ok(())
}

/// Stashes a structured LSM error so the leader propagates it verbatim after a loader failure.
fn cache_origin_err(raw_err: &RefCell<Option<LsmErr>>, err: LsmErr) -> CacheErr {
  let msg: Box<str> = err.to_string().into();
  *raw_err.borrow_mut() = Some(err);
  CacheErr::OriginUnavailable(msg)
}

fn cache_obj_err(raw_err: &RefCell<Option<LsmErr>>, msg: &'static str) -> CacheErr {
  cache_origin_err(raw_err, LsmErr::Obj(Box::from(msg)))
}

/// Resolves a `get_or_load` failure into either the leader's exact error or one bounded origin load.
async fn resolve_load_err<L: BlockLoader>(
  key: BlockKey,
  loader: &L,
  loaded: bool,
  raw_err: &RefCell<Option<LsmErr>>,
  cache_err: CacheErr,
) -> LsmResult<CachePayload> {
  if let Some(raw) = raw_err.borrow_mut().take() {
    return Err(raw);
  }
  if loaded || !is_local_cache_err(&cache_err) {
    return Err(LsmErr::Cache(cache_err.to_string().into()));
  }
  match loader.load_payload(key).await {
    Ok(payload) => Ok(payload),
    Err(load_err) => {
      if let Some(raw) = raw_err.borrow_mut().take() {
        return Err(raw);
      }
      Err(LsmErr::Cache(load_err.to_string().into()))
    }
  }
}

struct CoalescedMetaLoader<'a, O: ObjStore, C: BlockCache> {
  obj: &'a RetryingObj<O>,
  obj_key: &'a ObjKey,
  cache: &'a C,
  shard: ShardId,
  sst_id: u64,
  lead_idx: usize,
  reqs: &'a [(usize, BlockHandle, BlockKind)],
  loaded: Cell<bool>,
  raw_err: RefCell<Option<LsmErr>>,
  siblings: RefCell<BTreeMap<usize, BlockSlice<C::Block>>>,
}

impl<O: ObjStore, C: BlockCache> CoalescedMetaLoader<'_, O, C> {
  fn take_siblings(&self) -> BTreeMap<usize, BlockSlice<C::Block>> {
    self.siblings.take()
  }

  async fn load_meta(&self) -> CacheResult<CachePayload> {
    self.loaded.set(true);
    let mut misses: Vec<(usize, BlockHandle, BlockKind)> = Vec::with_capacity(self.reqs.len());
    for &(orig_idx, handle, kind) in self.reqs {
      if handle.len == 0 {
        return Err(cache_obj_err(&self.raw_err, "empty SST block fetch"));
      }
      if orig_idx != self.lead_idx && handle.len <= MAX_BLOCK_BYTE {
        let key = block_key(self.shard, self.sst_id, handle, kind);
        match try_get_cached_block(self.cache, key).await {
          Ok(Some(cached)) => {
            self
              .siblings
              .borrow_mut()
              .insert(orig_idx, BlockSlice::Cached(cached));
            continue;
          }
          Ok(None) => {}
          Err(err) => {
            *self.raw_err.borrow_mut() = Some(err);
            return Err(CacheErr::InvalidKey);
          }
        }
      }
      misses.push((orig_idx, handle, kind));
    }

    let inputs: Vec<CoalesceInput> = misses
      .iter()
      .enumerate()
      .map(|(miss_i, &(_, handle, _))| CoalesceInput {
        orig_idx: miss_i,
        off: handle.off,
        len: handle.len,
      })
      .collect();
    let ranges = coalesce_inputs(
      &inputs,
      DEFAULT_COALESCE_GAP_BYTES,
      MAX_COALESCE_RANGE_BYTES,
    );
    let mut lead_payload: Option<Rc<[u8]>> = None;
    for range in ranges {
      let raw = match self
        .obj
        .range_read(
          self.obj_key,
          RangeSpec {
            off: range.off,
            len: range.len,
          },
        )
        .await
      {
        Ok(raw) => raw,
        Err(obj_err) => return Err(cache_origin_err(&self.raw_err, map_obj_err(obj_err))),
      };
      if raw.len() != range.len as usize {
        return Err(cache_obj_err(
          &self.raw_err,
          "short SST coalesced metadata read",
        ));
      }
      let raw_rc = Rc::new(raw);
      for slice in &range.slices {
        let Some(end) = slice.rel_off.checked_add(slice.len) else {
          return Err(cache_obj_err(
            &self.raw_err,
            "coalesced metadata slice overflow",
          ));
        };
        let Some(bytes) = raw_rc.get(slice.rel_off..end) else {
          return Err(cache_obj_err(
            &self.raw_err,
            "invalid coalesced metadata slice",
          ));
        };
        let (orig_idx, handle, kind) = misses[slice.orig_idx];
        if let Err(err) = validate_sliced_block(kind, bytes) {
          *self.raw_err.borrow_mut() = Some(err);
          return Err(CacheErr::CorruptChecksum);
        }
        if orig_idx == self.lead_idx {
          lead_payload = Some(Rc::<[u8]>::from(bytes));
          continue;
        }
        if handle.len <= MAX_BLOCK_BYTE {
          let key = block_key(self.shard, self.sst_id, handle, kind);
          match self.cache.put_slice(key, bytes, CacheHint::MetaHigh) {
            Ok(AdmitDecision::Admit) => {}
            // Admission backpressure keeps the bypass payload for this scan.
            Ok(AdmitDecision::Reject | AdmitDecision::Throttled { .. }) => {}
            Err(err) if is_key_contract_err(&err) => {
              let cache_err = err.clone();
              *self.raw_err.borrow_mut() = Some(LsmErr::Cache(err.to_string().into()));
              return Err(cache_err);
            }
            // Local operational admission failures degrade to bypass payloads.
            Err(_) => {}
          }
        }
        self.siblings.borrow_mut().insert(
          orig_idx,
          BlockSlice::SharedWindow {
            buf: Rc::clone(&raw_rc),
            start: slice.rel_off,
            end,
          },
        );
      }
    }
    let Some(lead) = lead_payload else {
      return Err(cache_obj_err(
        &self.raw_err,
        "missing lead slice in coalesced metadata read",
      ));
    };
    Ok(CachePayload::Slice(lead))
  }
}

impl<O: ObjStore, C: BlockCache> BlockLoader for CoalescedMetaLoader<'_, O, C> {
  async fn load_payload(&self, _key: BlockKey) -> CacheResult<CachePayload> {
    self.load_meta().await
  }
}

/// Fetches a set of SST metadata blocks (`Filter`, `Index`, or partitioned index leaves),
/// coalescing uncached adjacent misses into bounded multi-block `range_read` calls and
/// sharing one cold window load across concurrent readers through the block cache.
pub(super) async fn fetch_coalesced_meta<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  sst_id: u64,
  requests: &[(usize, BlockHandle, BlockKind)],
) -> LsmResult<BTreeMap<usize, BlockSlice<C::Block>>> {
  let shard = ShardId::new(engine.inner.cfg.shard_id);
  let mut out: BTreeMap<usize, BlockSlice<C::Block>> = BTreeMap::new();
  let mut cacheable: Vec<(usize, BlockHandle, BlockKind)> = Vec::new();
  let mut oversize: Vec<(usize, BlockHandle, BlockKind)> = Vec::new();

  for &(orig_idx, handle, kind) in requests {
    if handle.len == 0 {
      return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
    }
    if handle.len <= MAX_BLOCK_BYTE {
      cacheable.push((orig_idx, handle, kind));
    } else {
      oversize.push((orig_idx, handle, kind));
    }
  }

  loop {
    let pending: Vec<(usize, BlockHandle, BlockKind)> = cacheable
      .iter()
      .copied()
      .filter(|&(orig_idx, ..)| !out.contains_key(&orig_idx))
      .collect();
    let Some(&(lead_idx, lead_handle, lead_kind)) = pending.first() else {
      break;
    };
    let lead_key = block_key(shard, sst_id, lead_handle, lead_kind);
    let loader = CoalescedMetaLoader {
      obj: &engine.inner.obj,
      obj_key,
      cache: &engine.inner.cache,
      shard,
      sst_id,
      lead_idx,
      reqs: &pending,
      loaded: Cell::new(false),
      raw_err: RefCell::new(None),
      siblings: RefCell::new(BTreeMap::new()),
    };
    match engine
      .inner
      .cache
      .get_or_load(lead_key, &loader, CacheHint::MetaHigh)
      .await
    {
      Ok(block) => {
        out.insert(lead_idx, BlockSlice::Cached(block));
        out.extend(loader.take_siblings());
      }
      Err(cache_err) => {
        let payload = resolve_load_err(
          lead_key,
          &loader,
          loader.loaded.get(),
          &loader.raw_err,
          cache_err,
        )
        .await?;
        out.insert(lead_idx, BlockSlice::BypassPayload(payload));
        out.extend(loader.take_siblings());
      }
    }
  }

  if !oversize.is_empty() {
    let inputs: Vec<CoalesceInput> = oversize
      .iter()
      .enumerate()
      .map(|(miss_i, &(_, handle, _))| CoalesceInput {
        orig_idx: miss_i,
        off: handle.off,
        len: handle.len,
      })
      .collect();
    let ranges = coalesce_inputs(
      &inputs,
      DEFAULT_COALESCE_GAP_BYTES,
      MAX_COALESCE_RANGE_BYTES,
    );
    for range in ranges {
      let raw = engine
        .inner
        .obj
        .range_read(
          obj_key,
          RangeSpec {
            off: range.off,
            len: range.len,
          },
        )
        .await
        .map_err(map_obj_err)?;
      if raw.len() != range.len as usize {
        return Err(LsmErr::Obj(Box::from("short SST coalesced metadata read")));
      }
      let raw_rc = Rc::new(raw);
      for slice in &range.slices {
        let Some(end) = slice.rel_off.checked_add(slice.len) else {
          return Err(LsmErr::Obj(Box::from("coalesced metadata slice overflow")));
        };
        let bytes = raw_rc
          .get(slice.rel_off..end)
          .ok_or_else(|| LsmErr::Obj(Box::from("invalid coalesced metadata slice")))?;
        let (orig_idx, _handle, kind) = oversize[slice.orig_idx];
        validate_sliced_block(kind, bytes)?;
        out.insert(
          orig_idx,
          BlockSlice::SharedWindow {
            buf: Rc::clone(&raw_rc),
            start: slice.rel_off,
            end,
          },
        );
      }
    }
  }

  Ok(out)
}

pub(super) struct DataWindowReq<'a, B> {
  pub(super) head_idx: usize,
  pub(super) lookahead: usize,
  pub(super) hint: CacheHint,
  pub(super) buffered: &'a BTreeMap<usize, BlockSlice<B>>,
}

struct CoalescedDataWindowLoader<'a, O: ObjStore, C: BlockCache> {
  obj: &'a RetryingObj<O>,
  obj_key: &'a ObjKey,
  cache: &'a C,
  shard: ShardId,
  sst_id: u64,
  blocks: &'a [(BlockHandle, Vec<u8>)],
  head_idx: usize,
  end_idx: usize,
  hint: CacheHint,
  buffered: &'a BTreeMap<usize, BlockSlice<C::Block>>,
  loaded: Cell<bool>,
  raw_err: RefCell<Option<LsmErr>>,
  siblings: RefCell<BTreeMap<usize, BlockSlice<C::Block>>>,
}

impl<O: ObjStore, C: BlockCache> CoalescedDataWindowLoader<'_, O, C> {
  fn take_siblings(&self) -> BTreeMap<usize, BlockSlice<C::Block>> {
    self.siblings.take()
  }

  async fn load_window(&self) -> CacheResult<CachePayload> {
    self.loaded.set(true);
    let head_handle = self.blocks[self.head_idx].0;
    if head_handle.len == 0 {
      return Err(cache_obj_err(&self.raw_err, "empty SST block fetch"));
    }
    let window_cap = self.end_idx - self.head_idx;
    let mut misses: Vec<(usize, BlockHandle)> = Vec::with_capacity(window_cap);
    let mut seen_offs: HashSet<u64> = HashSet::with_capacity(window_cap);
    seen_offs.insert(head_handle.off);
    misses.push((self.head_idx, head_handle));
    for idx in (self.head_idx + 1)..self.end_idx {
      if self.buffered.contains_key(&idx) {
        continue;
      }
      let handle = self.blocks[idx].0;
      if handle.len == 0 {
        return Err(cache_obj_err(&self.raw_err, "empty SST block fetch"));
      }
      if !seen_offs.insert(handle.off) {
        continue;
      }
      if handle.len <= MAX_BLOCK_BYTE {
        let key = block_key(self.shard, self.sst_id, handle, BlockKind::Data);
        match try_get_cached_block(self.cache, key).await {
          Ok(Some(cached)) => {
            self
              .siblings
              .borrow_mut()
              .insert(idx, BlockSlice::Cached(cached));
            continue;
          }
          Ok(None) => {}
          Err(err) => {
            *self.raw_err.borrow_mut() = Some(err);
            return Err(CacheErr::InvalidKey);
          }
        }
      }
      misses.push((idx, handle));
    }

    let inputs: Vec<CoalesceInput> = misses
      .iter()
      .enumerate()
      .map(|(miss_i, &(_, handle))| CoalesceInput {
        orig_idx: miss_i,
        off: handle.off,
        len: handle.len,
      })
      .collect();
    let ranges = coalesce_inputs(
      &inputs,
      DEFAULT_COALESCE_GAP_BYTES,
      MAX_COALESCE_RANGE_BYTES,
    );
    let Some(target_range) = ranges.into_iter().find(|r| {
      r.slices
        .iter()
        .any(|s| misses[s.orig_idx].0 == self.head_idx)
    }) else {
      return Err(cache_obj_err(
        &self.raw_err,
        "missing coalesced range for head SST block",
      ));
    };

    let raw = match self
      .obj
      .range_read(
        self.obj_key,
        RangeSpec {
          off: target_range.off,
          len: target_range.len,
        },
      )
      .await
    {
      Ok(raw) => raw,
      Err(obj_err) => return Err(cache_origin_err(&self.raw_err, map_obj_err(obj_err))),
    };
    if raw.len() != target_range.len as usize {
      return Err(cache_obj_err(
        &self.raw_err,
        "short SST coalesced data read",
      ));
    }

    let raw_rc = Rc::new(raw);
    let mut head_bytes: Option<&[u8]> = None;
    for slice in &target_range.slices {
      let Some(end) = slice.rel_off.checked_add(slice.len) else {
        return Err(cache_obj_err(
          &self.raw_err,
          "coalesced data slice overflow",
        ));
      };
      let Some(bytes) = raw_rc.get(slice.rel_off..end) else {
        return Err(cache_obj_err(&self.raw_err, "invalid coalesced data slice"));
      };
      let (block_idx, handle) = misses[slice.orig_idx];
      if block_idx == self.head_idx {
        head_bytes = Some(bytes);
        continue;
      }
      // Corrupt siblings are never admitted to the cache tier and stay as bypass payloads.
      if handle.len <= MAX_BLOCK_BYTE
        && self.hint != CacheHint::LowBypass
        && peek_block_codec(bytes).is_ok()
      {
        let key = block_key(self.shard, self.sst_id, handle, BlockKind::Data);
        match self.cache.put_slice(key, bytes, self.hint) {
          Ok(AdmitDecision::Admit) => {}
          // Admission backpressure keeps the bypass payload for this scan.
          Ok(AdmitDecision::Reject | AdmitDecision::Throttled { .. }) => {}
          Err(err) if is_key_contract_err(&err) => {
            let cache_err = err.clone();
            *self.raw_err.borrow_mut() = Some(LsmErr::Cache(err.to_string().into()));
            return Err(cache_err);
          }
          // Local operational admission failures degrade to bypass payloads.
          Err(_) => {}
        }
      }
      // Share the single range_read buffer across siblings without a second per-block copy.
      self.siblings.borrow_mut().insert(
        block_idx,
        BlockSlice::SharedWindow {
          buf: Rc::clone(&raw_rc),
          start: slice.rel_off,
          end,
        },
      );
    }
    let Some(head_bytes) = head_bytes else {
      return Err(cache_obj_err(
        &self.raw_err,
        "missing head slice in coalesced data range",
      ));
    };
    if let Err(fmt_err) = peek_block_codec(head_bytes) {
      *self.raw_err.borrow_mut() = Some(LsmErr::Format(fmt_err));
      return Err(CacheErr::CorruptChecksum);
    }
    Ok(CachePayload::Slice(Rc::<[u8]>::from(head_bytes)))
  }
}

impl<O: ObjStore, C: BlockCache> BlockLoader for CoalescedDataWindowLoader<'_, O, C> {
  async fn load_payload(&self, _key: BlockKey) -> CacheResult<CachePayload> {
    self.load_window().await
  }
}

/// Fetches the missed `req.head_idx` data block together with any uncached neighbors that coalesce
/// into the same contiguous `range_read` window, populating cache without crossing large gaps.
pub(super) async fn fetch_coalesced_data_window<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  sst_id: u64,
  blocks: &[(BlockHandle, Vec<u8>)],
  req: DataWindowReq<'_, C::Block>,
) -> LsmResult<BTreeMap<usize, BlockSlice<C::Block>>> {
  let DataWindowReq {
    head_idx,
    lookahead,
    hint,
    buffered,
  } = req;
  let shard = ShardId::new(engine.inner.cfg.shard_id);
  let head_handle = blocks[head_idx].0;
  if head_handle.len == 0 {
    return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
  }
  let end_idx = head_idx
    .saturating_add(lookahead.clamp(1, MAX_COALESCE_LOOKAHEAD_BLOCKS))
    .min(blocks.len());
  let loader = CoalescedDataWindowLoader {
    obj: &engine.inner.obj,
    obj_key,
    cache: &engine.inner.cache,
    shard,
    sst_id,
    blocks,
    head_idx,
    end_idx,
    hint,
    buffered,
    loaded: Cell::new(false),
    raw_err: RefCell::new(None),
    siblings: RefCell::new(BTreeMap::new()),
  };

  if head_handle.len > MAX_BLOCK_BYTE {
    let payload = match loader.load_window().await {
      Ok(payload) => payload,
      Err(cache_err) => {
        if let Some(raw) = loader.raw_err.borrow_mut().take() {
          return Err(raw);
        }
        return Err(LsmErr::Cache(cache_err.to_string().into()));
      }
    };
    let mut out = loader.take_siblings();
    out.insert(head_idx, BlockSlice::BypassPayload(payload));
    return Ok(out);
  }

  let head_key = block_key(shard, sst_id, head_handle, BlockKind::Data);
  match engine
    .inner
    .cache
    .get_or_load(head_key, &loader, hint)
    .await
  {
    Ok(block) => {
      let mut out = loader.take_siblings();
      out.insert(head_idx, BlockSlice::Cached(block));
      Ok(out)
    }
    Err(cache_err) => {
      let payload = resolve_load_err(
        head_key,
        &loader,
        loader.loaded.get(),
        &loader.raw_err,
        cache_err,
      )
      .await?;
      let mut out = loader.take_siblings();
      out.insert(head_idx, BlockSlice::BypassPayload(payload));
      Ok(out)
    }
  }
}
