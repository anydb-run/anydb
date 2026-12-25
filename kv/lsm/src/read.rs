//! Point SST reads, 64 KiB tail metadata coalescing, and hinted block loading.

use core::ops::Deref;

use anydb_kv_format::{
  CompressionKind, DataBlock, EntryKind, FOOTER_LEN, SST_TAIL_PREFETCH_BYTES, SstFilterRef,
  SstFooter, SstIndexRef, SstMeta, peek_block_codec, slice_in_window,
};
use anydb_spi_cache::{BlockCache, BlockKey, BlockKind, CacheHint, MAX_BLOCK_BYTE};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;
use hio_exec::try_now_ns;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{ObjBlockLoader, map_obj_err, sst_obj_key},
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

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  pub(crate) async fn get_in_sst(
    &self,
    meta: &SstMeta,
    key: &[u8],
  ) -> LsmResult<Option<Option<Vec<u8>>>> {
    let obj_key = sst_obj_key(self.inner.cfg.shard_id, meta)?;
    let footer = self.fetch_footer(&obj_key, meta).await?;
    let filter_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        footer.filter_off,
        footer.filter_len,
        BlockKind::Filter,
      )
      .await?;
    let filter = decode_filter_slice(&filter_raw)?;
    let key_hash = filter.key_domain().hash_key(key);
    if !filter.may_contain_hash(key_hash) {
      return Ok(None);
    }

    let index_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        footer.index_off,
        footer.index_len,
        BlockKind::Index,
      )
      .await?;
    let top_index = decode_index_slice(&index_raw)?;
    let Some(mut handle) = top_index.find_handle(key)? else {
      return Ok(None);
    };
    if top_index.is_partitioned() {
      let part_raw = self
        .fetch_block(
          &obj_key,
          meta.sst_id,
          handle.off,
          handle.len,
          BlockKind::Index,
        )
        .await?;
      let part_index = decode_index_slice(&part_raw)?;
      let Some(leaf_handle) = part_index.find_handle(key)? else {
        return Ok(None);
      };
      handle = leaf_handle;
    }

    let t0 = try_now_ns().unwrap_or(0);
    let block_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        handle.off,
        handle.len,
        BlockKind::Data,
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
    match block.get(key)? {
      Some((EntryKind::Put, val)) => Ok(Some(Some(val))),
      Some((EntryKind::Delete, _)) => Ok(Some(None)),
      None => Ok(None),
    }
  }

  /// Decodes the SST footer, coalescing filter + index into one <= 64 KiB origin tail read on miss.
  pub(crate) async fn fetch_footer(
    &self,
    obj_key: &ObjKey,
    meta: &SstMeta,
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
    if let Some(cached) = self
      .inner
      .cache
      .get(footer_key)
      .await
      .map_err(|e| LsmErr::Cache(e.to_string().into()))?
    {
      return Ok(SstFooter::decode(&cached)?);
    }

    let tail_off = meta
      .size_byte
      .saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
    let tail_len = u32::try_from(meta.size_byte - tail_off)
      .map_err(|_| LsmErr::Obj(Box::from("sst tail window exceeds u32 range")))?;
    let tail_bytes = self
      .inner
      .obj
      .range_read(
        obj_key,
        RangeSpec {
          off: tail_off,
          len: tail_len,
        },
      )
      .await
      .map_err(map_obj_err)?;
    if tail_bytes.len() != tail_len as usize {
      return Err(LsmErr::Obj(Box::from("short SST tail window read")));
    }

    let footer_slice = &tail_bytes[tail_bytes.len() - FOOTER_LEN..];
    let footer = SstFooter::decode(footer_slice)?;
    let _ = self.inner.cache.put(
      footer_key,
      AlignedBuf::from_slice(footer_slice),
      CacheHint::MetaHigh,
    );
    self
      .cache_tail_section(
        meta,
        tail_off,
        &tail_bytes,
        (footer.filter_off, footer.filter_len, BlockKind::Filter),
      )
      .await;
    self
      .cache_tail_section(
        meta,
        tail_off,
        &tail_bytes,
        (footer.index_off, footer.index_len, BlockKind::Index),
      )
      .await;
    Ok(footer)
  }

  async fn cache_tail_section(
    &self,
    meta: &SstMeta,
    tail_off: u64,
    tail_bytes: &[u8],
    section: (u64, u32, BlockKind),
  ) {
    let (sec_off, sec_len, kind) = section;
    let sec_end = sec_off.saturating_add(u64::from(sec_len));
    if sec_len == 0 || sec_len > MAX_BLOCK_BYTE || sec_off < tail_off || sec_end > meta.size_byte {
      return;
    }
    if let Some(slice) = slice_in_window(tail_bytes, tail_off, sec_off, sec_len) {
      if kind == BlockKind::Filter && SstFilterRef::decode(slice).is_err() {
        return;
      }
      if kind == BlockKind::Index && SstIndexRef::decode_checked(slice).is_err() {
        return;
      }
      let key = BlockKey {
        shard: ShardId::new(self.inner.cfg.shard_id),
        sst_id: meta.sst_id,
        block_off: sec_off,
        block_len: sec_len,
        kind,
      };
      let _ = self
        .inner
        .cache
        .put(key, AlignedBuf::from_slice(slice), CacheHint::MetaHigh);
    }
  }

  pub(crate) async fn fetch_block(
    &self,
    obj_key: &ObjKey,
    sst_id: u64,
    block_off: u64,
    block_len: u32,
    kind: BlockKind,
  ) -> LsmResult<BlockSlice<C::Block>> {
    let hint = match kind {
      BlockKind::Data => CacheHint::Normal,
      BlockKind::Index | BlockKind::Filter | BlockKind::Meta => CacheHint::MetaHigh,
    };
    self
      .fetch_block_with_hint(
        obj_key,
        BlockReq {
          sst_id,
          off: block_off,
          len: block_len,
          kind,
        },
        hint,
      )
      .await
  }

  pub(crate) async fn fetch_block_with_hint(
    &self,
    obj_key: &ObjKey,
    req: BlockReq,
    hint: CacheHint,
  ) -> LsmResult<BlockSlice<C::Block>> {
    if req.len == 0 {
      return Err(LsmErr::Obj(Box::from("empty SST block fetch")));
    }
    if req.len > MAX_BLOCK_BYTE {
      let bytes = self
        .inner
        .obj
        .range_read(
          obj_key,
          RangeSpec {
            off: req.off,
            len: req.len,
          },
        )
        .await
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
    let loader = ObjBlockLoader::new(&self.inner.obj, obj_key);
    self
      .inner
      .cache
      .get_or_load(key, &loader, hint)
      .await
      .map(BlockSlice::Cached)
      .map_err(|e| LsmErr::Cache(e.to_string().into()))
  }
}
