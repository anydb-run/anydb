//! `anydb_spi_cache` [`BlockCache`] adapter over `hio_cache::HybridCache`.

use core::ops::Deref;
use std::rc::Rc;

use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey as SpiBlockKey, BlockKind as SpiBlockKind, BlockLoader,
  CacheErr, CacheHint as SpiCacheHint, CacheResult, CacheStat, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::ObjStore;
use hio_buf::AlignedBuf;
use hio_cache::{
  AdmissionPicker, BlockKey as HioBlockKey, BlockKind as HioBlockKind, CacheBytes,
  CacheHint as HioCacheHint, DiskCacheErr,
};
use hio_trait::FsExtDriver;

use crate::hybrid::HybridCache;

/// Zero-copy shared block handle returned by [`HybridCache`] hits and coalesced loads.
#[derive(Clone, Debug)]
#[repr(transparent)]
pub struct HybridBlock(pub(crate) CacheBytes);

impl AsRef<[u8]> for HybridBlock {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.0.as_slice()
  }
}

impl Deref for HybridBlock {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.0.as_slice()
  }
}

#[inline]
const fn to_hio_kind(kind: SpiBlockKind) -> HioBlockKind {
  match kind {
    SpiBlockKind::Data => HioBlockKind::Data,
    SpiBlockKind::Index => HioBlockKind::Index,
    SpiBlockKind::Filter => HioBlockKind::Filter,
    SpiBlockKind::Meta => HioBlockKind::Meta,
  }
}

#[inline]
const fn to_hio_key(key: SpiBlockKey) -> HioBlockKey {
  HioBlockKey {
    shard_id: key.shard.0,
    obj_id: key.sst_id,
    block_off: key.block_off,
    block_len: key.block_len,
    block_kind: to_hio_kind(key.kind),
  }
}

#[inline]
const fn to_hio_hint(hint: SpiCacheHint) -> HioCacheHint {
  match hint {
    SpiCacheHint::LowBypass => HioCacheHint::LowBypass,
    SpiCacheHint::Normal => HioCacheHint::Normal,
    SpiCacheHint::MetaHigh => HioCacheHint::MetaHigh,
  }
}

fn validate_block_len_matches(key: SpiBlockKey, len: usize) -> CacheResult<()> {
  if len == 0 || len > MAX_BLOCK_BYTE as usize {
    return Err(CacheErr::BlockTooLarge {
      byte_len: len.min(u32::MAX as usize) as u32,
    });
  }
  key.validate_block_len()?;
  if len != key.block_len as usize {
    return Err(CacheErr::InvalidKey);
  }
  Ok(())
}

fn map_disk_err(err: DiskCacheErr) -> CacheErr {
  match err {
    DiskCacheErr::Corrupt => CacheErr::CorruptChecksum,
    other => CacheErr::Internal(other.to_string().into()),
  }
}

impl<O: ObjStore, D: FsExtDriver, A: AdmissionPicker> BlockCache for HybridCache<O, D, A> {
  type Block = HybridBlock;

  async fn get(&self, key: SpiBlockKey) -> CacheResult<Option<Self::Block>> {
    key.validate_block_len()?;
    match self.inner.get_fenced_bytes(to_hio_key(key)).await {
      Ok(Some(bytes)) => Ok(Some(HybridBlock(bytes))),
      Ok(None) => Ok(None),
      Err(err) => Err(map_disk_err(err)),
    }
  }

  async fn get_or_load<L: BlockLoader>(
    &self,
    key: SpiBlockKey,
    loader: &L,
    hint: SpiCacheHint,
  ) -> CacheResult<Self::Block> {
    key.validate_block_len()?;
    let hio_key = to_hio_key(key);
    let hio_hint = to_hio_hint(hint);
    let bytes = self
      .inner
      .get_or_load_with(
        hio_key,
        hio_hint,
        || async {
          let loaded = loader.load(key).await?;
          validate_block_len_matches(key, loaded.len())?;
          Ok(CacheBytes::Aligned(Rc::new(loaded)))
        },
        map_disk_err,
        CacheErr::Internal,
      )
      .await?;
    Ok(HybridBlock(bytes))
  }

  fn put(
    &self,
    key: SpiBlockKey,
    data: AlignedBuf,
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    validate_block_len_matches(key, data.len())?;
    let hio_key = to_hio_key(key);
    let hio_hint = to_hio_hint(hint);

    if hint == SpiCacheHint::LowBypass {
      self.inner.record_admit_reject();
      return Ok(AdmitDecision::Reject);
    }
    if !self.inner.admit_for_put(hio_key, data.len(), hio_hint) {
      self.inner.record_admit_reject();
      return Ok(AdmitDecision::Reject);
    }
    if let Some(retry_ms) = self.inner.try_throttle_for_put(data.len()) {
      return Ok(AdmitDecision::Throttled { retry_ms });
    }

    let bytes = CacheBytes::Aligned(Rc::new(data));
    self.inner.replace_admitted_bytes(hio_key, bytes, hio_hint);
    Ok(AdmitDecision::Admit)
  }

  fn invalidate(&self, key: SpiBlockKey) -> CacheResult<bool> {
    key.validate_block_len()?;
    Ok(self.inner.invalidate(to_hio_key(key)))
  }

  fn stat(&self) -> CacheStat {
    let hio = self.inner.stats();
    CacheStat {
      hits: hio.hits,
      misses: hio.misses,
      mem_byte: hio.mem_byte,
      disk_byte: self.inner.disk().live_bytes(),
      admit_reject_cnt: hio.admit_reject_cnt.saturating_add(hio.write_rejected),
      throttle_cnt: hio.write_throttled,
      evict_cnt: hio
        .mem_evicted
        .saturating_add(self.inner.disk().evicted_entry_cnt()),
      corrupt_cnt: hio.corrupt_cnt,
      singleflight_join_cnt: hio.coalesced_hit,
    }
  }
}
