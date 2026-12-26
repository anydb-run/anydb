//! Point SST reads, 64 KiB tail metadata coalescing, and hinted block loading.

use core::{
  cell::{Cell, RefCell},
  ops::Deref,
};

use anydb_kv_format::{
  CompressionKind, DataBlock, EntryKind, FOOTER_LEN, SST_TAIL_PREFETCH_BYTES, SstFilterRef,
  SstFooter, SstIndexRef, SstMeta, peek_block_codec, slice_in_window,
};
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CacheResult, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;
use hio_exec::try_now_ns;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{ObjBlockLoader, SstReadSession, map_obj_err, sst_obj_key},
  retrying_obj::RetryingObj,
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
}

impl<B: Deref<Target = [u8]>> Deref for BlockSlice<B> {
  type Target = [u8];

  fn deref(&self) -> &[u8] {
    match self {
      Self::Cached(block) => block.deref(),
      Self::Bypass(raw) => raw.as_slice(),
    }
  }
}

pub(crate) fn decode_filter_slice<B: Deref<Target = [u8]>>(
  slice: &BlockSlice<B>,
) -> LsmResult<SstFilterRef<'_>> {
  match slice {
    BlockSlice::Cached(block) => Ok(SstFilterRef::from_verified(block)?),
    BlockSlice::Bypass(raw) => Ok(SstFilterRef::decode(raw)?),
  }
}

pub(crate) fn decode_index_slice<B: Deref<Target = [u8]>>(
  slice: &BlockSlice<B>,
) -> LsmResult<SstIndexRef<'_>> {
  match slice {
    BlockSlice::Cached(block) => Ok(SstIndexRef::from_verified(block)?),
    BlockSlice::Bypass(raw) => Ok(SstIndexRef::decode_checked(raw)?),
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
    let (sec_off, sec_len, kind) = section;
    if let Some(slice) = self.extract_tail_section(tail_off, tail_bytes, section)? {
      let key = BlockKey {
        shard: self.shard,
        sst_id: self.meta.sst_id,
        block_off: sec_off,
        block_len: sec_len,
        kind,
      };
      let _ = self
        .cache
        .put(key, AlignedBuf::from_slice(slice), CacheHint::MetaHigh)?;
    }
    Ok(())
  }
}

impl<O: ObjStore, C: BlockCache> BlockLoader for TailFooterLoader<'_, O, C> {
  async fn load(&self, _key: BlockKey) -> CacheResult<AlignedBuf> {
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
      return Ok(AlignedBuf::from_slice(filter_slice));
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
      return Ok(AlignedBuf::from_slice(index_slice));
    }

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
    Ok(AlignedBuf::from_slice(footer_slice))
  }
}

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  pub(crate) async fn get_in_sst(
    &self,
    meta: &SstMeta,
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    let obj_key = sst_obj_key(self.inner.cfg.shard_id, meta)?;
    let sess = SstReadSession::new(&self.inner.obj, &obj_key);
    let footer = self.fetch_footer_inner(&obj_key, meta, Some(&sess)).await?;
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
    let codec = peek_block_codec(&block_raw).ok();
    let block = DataBlock::decode(&block_raw)?;
    let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
    {
      let mut ts = self.inner.tier_stats.borrow_mut();
      let len = block_raw.len() as u64;
      if codec == Some(CompressionKind::Raw) {
        ts.off_read.record(len, elapsed_ns);
      } else if meta.level >= 2 {
        ts.cold_read.record(len, elapsed_ns);
      } else {
        ts.hot_read.record(len, elapsed_ns);
      }
    }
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
  ) -> LsmResult<SstFooter> {
    self.fetch_footer_inner(obj_key, meta, None).await
  }

  async fn fetch_footer_inner(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
    session: Option<&SstReadSession<'_, RetryingObj<O>>>,
  ) -> LsmResult<SstFooter> {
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
    };
    let block = match self
      .inner
      .cache
      .get_or_load(footer_key, &loader, CacheHint::MetaHigh)
      .await
    {
      Ok(block) => block,
      Err(cache_err) => {
        if let Some(raw_err) = loader.raw_err.borrow_mut().take() {
          return Err(raw_err);
        }
        return Err(LsmErr::Cache(cache_err.to_string().into()));
      }
    };
    let footer = SstFooter::decode(&block)?;
    if !loader.loaded.get() {
      self
        .coalesce_evicted_tail_meta(obj_key, shard, meta, (footer_off, &footer), session)
        .await?;
    }
    Ok(footer)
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
    let filter_missing = self
      .inner
      .cache
      .get(filter_key)
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?
      .is_none();
    let index_missing = self
      .inner
      .cache
      .get(index_key)
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?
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
    };
    if let Err(cache_err) = self
      .inner
      .cache
      .get_or_load(target_key, &tail_loader, CacheHint::MetaHigh)
      .await
    {
      if let Some(raw_err) = tail_loader.raw_err.borrow_mut().take() {
        return Err(raw_err);
      }
      return Err(LsmErr::Cache(cache_err.to_string().into()));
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
    let loader = ObjBlockLoader::with_session(&self.inner.obj, obj_key, session);
    self
      .inner
      .cache
      .get_or_load(key, &loader, hint)
      .await
      .map(BlockSlice::Cached)
      .map_err(|e| LsmErr::Cache(e.to_string().into()))
  }
}
