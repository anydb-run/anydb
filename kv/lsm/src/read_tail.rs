//! Coalesced SST tail-window footer, filter, and index loading without duplicate cache lookups.

use core::{
  cell::{Cell, RefCell},
  cmp::Ordering,
};
use std::rc::Rc;

use anydb_kv_format::{
  FOOTER_LEN, FilterKeyDomain, SST_TAIL_PREFETCH_BYTES, SstFilterRef, SstFooter, SstIndexRef,
  SstMeta, slice_in_window,
};
use anydb_obj_common::RetryingObj;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CachePayload,
  CacheResult, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{SstReadSession, compare_domain_keys, domain_max, domain_min, map_obj_err},
  read::{BlockSlice, decode_filter_slice, fallback_origin_load, try_get_cached_block},
};

/// Filter probe specification matching either an exact domain key or a scan/prefix query.
#[derive(Clone, Copy)]
pub(crate) enum FilterProbe<'a> {
  Exact(&'a [u8]),
  Scan {
    domain: FilterKeyDomain,
    start: &'a [u8],
    end: &'a [u8],
    min_key: &'a [u8],
    max_key: &'a [u8],
    prefix_hint: Option<&'a [u8]>,
    point_prefix: Option<(&'a [u8], u64)>,
  },
}

impl FilterProbe<'_> {
  #[inline]
  pub(crate) fn matches(self, filter: &SstFilterRef<'_>) -> bool {
    match self {
      Self::Exact(key) => filter.may_contain(key),
      Self::Scan {
        domain,
        start,
        end,
        min_key,
        max_key,
        prefix_hint,
        point_prefix,
      } => {
        if filter.key_domain() != domain {
          return true;
        }
        if let Some((pfx, pfx_hash)) = point_prefix
          && filter.key_domain() == FilterKeyDomain::UserKeyPrefix
          && !filter.may_contain_prefix_hash(pfx, end, pfx_hash)
        {
          return false;
        }
        if let Some(prefix) = prefix_hint
          && !filter.may_contain_prefix(prefix)
        {
          return false;
        }
        let lo = domain_max(domain, start, min_key);
        let hi = if end.is_empty() {
          max_key
        } else {
          domain_min(domain, max_key, end)
        };
        compare_domain_keys(domain, lo, hi) == Ordering::Greater || filter.may_have_range(lo, hi)
      }
    }
  }
}

/// Tail-window filter and index slices captured or reused while resolving an SST footer.
pub(crate) struct TailMeta<B> {
  pub(crate) filter: Option<BlockSlice<B>>,
  pub(crate) index: Option<BlockSlice<B>>,
}

impl<B> Default for TailMeta<B> {
  fn default() -> Self {
    Self {
      filter: None,
      index: None,
    }
  }
}

struct TailFooterLoader<'a, O, C: BlockCache> {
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
  captured: RefCell<TailMeta<C::Block>>,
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
  ) -> CacheResult<Option<BlockSlice<C::Block>>> {
    let Some(slice) = self.extract_tail_section(tail_off, tail_bytes, section)? else {
      return Ok(None);
    };
    self.put_cached_tail_section(section, slice)?;
    Ok(Some(BlockSlice::BypassPayload(CachePayload::Slice(Rc::<
      [u8],
    >::from(
      slice,
    )))))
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
      if self.capture_tail {
        let index = self.capture_tail_section(
          tail_off,
          &tail_bytes,
          (footer.index_off, footer.index_len, BlockKind::Index),
        )?;
        self.captured.borrow_mut().index = index;
      } else {
        self.cache_tail_section(
          tail_off,
          &tail_bytes,
          (footer.index_off, footer.index_len, BlockKind::Index),
        )?;
      }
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

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Decodes the SST footer, coalescing concurrent cold tail misses and populating filter + index.
  pub(crate) async fn fetch_footer(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
  ) -> LsmResult<(SstFooter, TailMeta<C::Block>)> {
    self.fetch_footer_inner(obj_key, meta, None, None).await
  }

  pub(crate) async fn fetch_footer_inner(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
    filter_probe: Option<FilterProbe<'_>>,
  ) -> LsmResult<(SstFooter, TailMeta<C::Block>)> {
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
      capture_tail: true,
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
    let tail_meta = if loader.loaded.get() {
      loader.captured.into_inner()
    } else {
      self
        .coalesce_evicted_tail_meta(obj_key, meta, (footer_off, &footer), session, filter_probe)
        .await?
    };
    Ok((footer, tail_meta))
  }

  async fn coalesce_evicted_tail_meta(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
    footer: (u64, &SstFooter),
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
    filter_probe: Option<FilterProbe<'_>>,
  ) -> LsmResult<TailMeta<C::Block>> {
    let shard = ShardId::new(self.inner.cfg.shard_id);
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
      return Ok(TailMeta::default());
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
    if let Some(filter_block) = try_get_cached_block(&self.inner.cache, filter_key).await? {
      let filter_slice = BlockSlice::Cached(filter_block);
      if let Some(probe) = filter_probe
        && !probe.matches(&decode_filter_slice(&filter_slice)?)
      {
        return Ok(TailMeta {
          filter: Some(filter_slice),
          index: None,
        });
      }
      if let Some(index_block) = try_get_cached_block(&self.inner.cache, index_key).await? {
        return Ok(TailMeta {
          filter: Some(filter_slice),
          index: Some(BlockSlice::Cached(index_block)),
        });
      }
      let idx_loader = TailFooterLoader {
        obj: &self.inner.obj,
        obj_key,
        session,
        shard,
        meta,
        footer_off,
        cache: &self.inner.cache,
        return_kind: BlockKind::Index,
        loaded: Cell::new(false),
        raw_err: RefCell::new(None),
        capture_tail: false,
        captured: RefCell::new(TailMeta::default()),
      };
      let index_slice = match self
        .inner
        .cache
        .get_or_load(index_key, &idx_loader, CacheHint::MetaHigh)
        .await
      {
        Ok(block) => BlockSlice::Cached(block),
        Err(cache_err) => {
          let bytes = fallback_origin_load(
            index_key,
            &idx_loader,
            idx_loader.loaded.get(),
            Some(&idx_loader.raw_err),
            cache_err,
          )
          .await?;
          BlockSlice::BypassPayload(bytes)
        }
      };
      return Ok(TailMeta {
        filter: Some(filter_slice),
        index: Some(index_slice),
      });
    }

    let tail_loader = TailFooterLoader {
      obj: &self.inner.obj,
      obj_key,
      session,
      shard,
      meta,
      footer_off,
      cache: &self.inner.cache,
      return_kind: BlockKind::Filter,
      loaded: Cell::new(false),
      raw_err: RefCell::new(None),
      capture_tail: true,
      captured: RefCell::new(TailMeta::default()),
    };
    let filter_slice = match self
      .inner
      .cache
      .get_or_load(filter_key, &tail_loader, CacheHint::MetaHigh)
      .await
    {
      Ok(block) => BlockSlice::Cached(block),
      Err(cache_err) => {
        let bytes = fallback_origin_load(
          filter_key,
          &tail_loader,
          tail_loader.loaded.get(),
          Some(&tail_loader.raw_err),
          cache_err,
        )
        .await?;
        BlockSlice::BypassPayload(bytes)
      }
    };
    let mut out = tail_loader.captured.into_inner();
    out.filter = Some(filter_slice);
    Ok(out)
  }
}
