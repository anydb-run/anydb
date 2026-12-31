//! `anydb_spi_cache` [`BlockCache`] adapter over `hio_cache::HybridCache`.

use core::ops::Deref;
use std::rc::Rc;

use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey as SpiBlockKey, BlockKind as SpiBlockKind, BlockLoader,
  CacheErr, CacheHint as SpiCacheHint, CachePayload, CacheResult, CacheStat,
};
use hio_buf::AlignedBuf;
use hio_cache::{
  AdmissionPicker, BlockKey as HioBlockKey, BlockKind as HioBlockKind, CacheBytes,
  CacheHint as HioCacheHint, DiskCacheErr, HybridLoadErr, PutOutcome,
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

const _: () = {
  assert!(HioBlockKind::Data as u8 == SpiBlockKind::Data as u8);
  assert!(HioBlockKind::Index as u8 == SpiBlockKind::Index as u8);
  assert!(HioBlockKind::Filter as u8 == SpiBlockKind::Filter as u8);
  assert!(HioBlockKind::Meta as u8 == SpiBlockKind::Meta as u8);
  assert!(HioCacheHint::LowBypass as u8 == SpiCacheHint::LowBypass as u8);
  assert!(HioCacheHint::Normal as u8 == SpiCacheHint::Normal as u8);
  assert!(HioCacheHint::MetaHigh as u8 == SpiCacheHint::MetaHigh as u8);
};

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

fn map_disk_err(err: DiskCacheErr) -> CacheErr {
  match err {
    DiskCacheErr::Corrupt => CacheErr::CorruptChecksum,
    other => CacheErr::Internal(other.to_string().into()),
  }
}

fn to_load_err(err: CacheErr) -> HybridLoadErr {
  match err {
    CacheErr::InvalidKey => HybridLoadErr::InvalidKey,
    CacheErr::BlockTooLarge { byte_len } => HybridLoadErr::BlockTooLarge { byte_len },
    CacheErr::CorruptChecksum => HybridLoadErr::CorruptChecksum,
    CacheErr::OriginUnavailable(msg) => HybridLoadErr::OriginUnavailable(msg),
    CacheErr::RegionFull => HybridLoadErr::RegionFull,
    CacheErr::Throttled { retry_ms } => HybridLoadErr::Throttled { retry_ms },
    CacheErr::Internal(msg) => HybridLoadErr::Other(msg),
  }
}

fn from_load_err(err: HybridLoadErr) -> CacheErr {
  match err {
    HybridLoadErr::InvalidKey => CacheErr::InvalidKey,
    HybridLoadErr::BlockTooLarge { byte_len } => CacheErr::BlockTooLarge { byte_len },
    HybridLoadErr::CorruptChecksum => CacheErr::CorruptChecksum,
    HybridLoadErr::OriginUnavailable(msg) => CacheErr::OriginUnavailable(msg),
    HybridLoadErr::RegionFull => CacheErr::RegionFull,
    HybridLoadErr::Throttled { retry_ms } => CacheErr::Throttled { retry_ms },
    HybridLoadErr::Disk(err) => map_disk_err(err),
    HybridLoadErr::Other(msg) => CacheErr::Internal(msg),
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> HybridCache<D, A> {
  fn put_cache_bytes(
    &self,
    key: SpiBlockKey,
    bytes: CacheBytes,
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    key.validate_payload_len(bytes.len())?;
    match self
      .inner
      .put_bytes(to_hio_key(key), bytes, to_hio_hint(hint))
    {
      PutOutcome::Admit => Ok(AdmitDecision::Admit),
      PutOutcome::Reject => Ok(AdmitDecision::Reject),
      PutOutcome::Throttled { retry_ms } => Ok(AdmitDecision::Throttled { retry_ms }),
    }
  }
}

impl<D: FsExtDriver, A: AdmissionPicker> BlockCache for HybridCache<D, A> {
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
      .get_or_load_with(hio_key, hio_hint, || async {
        let loaded = loader.load_payload(key).await.map_err(to_load_err)?;
        key
          .validate_payload_len(loaded.len())
          .map_err(to_load_err)?;
        Ok(match loaded {
          CachePayload::Slice(rc) => CacheBytes::Slice(rc),
          CachePayload::Aligned(abuf) => CacheBytes::Aligned(Rc::new(abuf)),
        })
      })
      .await
      .map_err(from_load_err)?;
    Ok(HybridBlock(bytes))
  }

  fn put(
    &self,
    key: SpiBlockKey,
    data: AlignedBuf,
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    self.put_cache_bytes(key, CacheBytes::Aligned(Rc::new(data)), hint)
  }

  fn put_slice(
    &self,
    key: SpiBlockKey,
    data: &[u8],
    hint: SpiCacheHint,
  ) -> CacheResult<AdmitDecision> {
    key.validate_payload_len(data.len())?;
    self.put_cache_bytes(key, CacheBytes::Slice(Rc::<[u8]>::from(data)), hint)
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
      singleflight_join_cnt: hio.coalesced_join,
    }
  }
}
