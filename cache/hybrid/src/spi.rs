//! `anydb_spi_cache` [`BlockCache`] adapter over real `hio_cache::HybridCache`.

use core::{cell::RefCell, ops::Deref};
use std::rc::Rc;

use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey as SpiBlockKey, BlockKind as SpiBlockKind, BlockLoader,
  CacheErr, CacheHint as SpiCacheHint, CacheResult, CacheStat, MAX_BLOCK_BYTE,
};
use anydb_spi_obj::ObjStore;
use hio_buf::AlignedBuf;
use hio_cache::{
  BlockKey as HioBlockKey, BlockKind as HioBlockKind, CacheBytes, CacheHint as HioCacheHint,
  DiskCacheErr,
};
use hio_trait::FsExtDriver;

use crate::hybrid::{FlightEntry, FlightKey, FlightSlot, HybridCache, KeyFlightState, SpiState};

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

struct FlightActiveGuard<'a> {
  spi: &'a RefCell<SpiState>,
  flight_key: FlightKey,
}

impl Drop for FlightActiveGuard<'_> {
  fn drop(&mut self) {
    let mut spi = self.spi.borrow_mut();
    spi.active_flights.remove(&self.flight_key);
    let remove_kf = if let Some(kf) = spi.key_flights.get_mut(&self.flight_key.0) {
      kf.active_cnt = kf.active_cnt.saturating_sub(1);
      kf.active_cnt == 0
    } else {
      false
    };
    if remove_kf {
      spi.key_flights.remove(&self.flight_key.0);
    }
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

impl<O: ObjStore, D: FsExtDriver> HybridCache<O, D> {
  fn bump_active_flight_gen(&self, key: SpiBlockKey) {
    let mut spi = self.spi.borrow_mut();
    let next = spi.next_gen.wrapping_add(1).max(1);
    if let Some(kf) = spi.key_flights.get_mut(&key) {
      let old_gen = kf.cur_gen;
      kf.cur_gen = next;
      spi.next_gen = next;
      if let Some(entry) = spi.active_flights.get_mut(&(key, old_gen)) {
        entry.invalidated = true;
      }
    }
  }

  #[inline]
  fn flight_invalidated(&self, flight_key: FlightKey) -> bool {
    self
      .spi
      .borrow()
      .active_flights
      .get(&flight_key)
      .is_none_or(|entry| entry.invalidated)
  }
}

impl<O: ObjStore, D: FsExtDriver> BlockCache for HybridCache<O, D> {
  type Block = HybridBlock;

  async fn get(&self, key: SpiBlockKey) -> CacheResult<Option<Self::Block>> {
    key.validate_block_len()?;
    let hio_key = to_hio_key(key);
    self.inner.record_access(hio_key);
    let in_flight = {
      let spi = self.spi.borrow();
      spi
        .key_flights
        .get(&key)
        .is_some_and(|kf| spi.active_flights.contains_key(&(key, kf.cur_gen)))
    };
    if in_flight {
      self.spi.borrow_mut().misses += 1;
      return Ok(None);
    }
    match self
      .inner
      .get_cached_bytes(hio_key, HioCacheHint::Normal)
      .await
    {
      Ok(Some(bytes)) => {
        self.spi.borrow_mut().hits += 1;
        Ok(Some(HybridBlock(bytes)))
      }
      Ok(None) => {
        self.spi.borrow_mut().misses += 1;
        Ok(None)
      }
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
    self.inner.record_access(hio_key);
    loop {
      let has_flight = {
        let spi = self.spi.borrow();
        spi
          .key_flights
          .get(&key)
          .is_some_and(|kf| spi.active_flights.contains_key(&(key, kf.cur_gen)))
      };
      if !has_flight {
        match self.inner.get_cached_bytes(hio_key, hio_hint).await {
          Ok(Some(bytes)) => {
            self.spi.borrow_mut().hits += 1;
            return Ok(HybridBlock(bytes));
          }
          Ok(None) | Err(DiskCacheErr::Corrupt) => {}
          Err(err) => return Err(map_disk_err(err)),
        }
      }

      let cur_gen = self
        .spi
        .borrow()
        .key_flights
        .get(&key)
        .map_or(0, |kf| kf.cur_gen);
      let flight_key = (key, cur_gen);
      match self.flight.enter(flight_key) {
        Some(lead) => {
          let slot: FlightSlot = Rc::new(RefCell::new(None));
          {
            let mut spi = self.spi.borrow_mut();
            let kf = spi.key_flights.entry(key).or_insert(KeyFlightState {
              cur_gen,
              active_cnt: 0,
            });
            kf.active_cnt += 1;
            spi.active_flights.insert(
              flight_key,
              FlightEntry {
                slot: Rc::clone(&slot),
                invalidated: false,
              },
            );
          }
          let guard = FlightActiveGuard {
            spi: &self.spi,
            flight_key,
          };

          if let Ok(Some(bytes)) = self.inner.get_cached_bytes(hio_key, hio_hint).await
            && !self.flight_invalidated(flight_key)
          {
            self.spi.borrow_mut().hits += 1;
            let block = HybridBlock(bytes);
            *slot.borrow_mut() = Some(Ok(block.clone()));
            drop(guard);
            drop(lead);
            return Ok(block);
          }

          self.spi.borrow_mut().misses += 1;
          self.inner.record_obj_fetch();
          let loaded = match loader.load(key).await {
            Ok(buf) => buf,
            Err(err) => {
              *slot.borrow_mut() = Some(Err(err.clone()));
              drop(guard);
              drop(lead);
              return Err(err);
            }
          };
          if let Err(err) = validate_block_len_matches(key, loaded.len()) {
            *slot.borrow_mut() = Some(Err(err.clone()));
            drop(guard);
            drop(lead);
            return Err(err);
          }

          let still_valid = !self.flight_invalidated(flight_key);
          let bytes = CacheBytes::Aligned(Rc::new(loaded));
          if still_valid && hint != SpiCacheHint::LowBypass {
            self.inner.insert_bytes(hio_key, bytes.clone(), hio_hint);
          } else if hint == SpiCacheHint::LowBypass {
            self.inner.record_bypass();
          }

          let block = HybridBlock(bytes);
          *slot.borrow_mut() = Some(Ok(block.clone()));
          drop(guard);
          drop(lead);
          return Ok(block);
        }
        None => {
          let slot = self
            .spi
            .borrow()
            .active_flights
            .get(&flight_key)
            .map(|entry| Rc::clone(&entry.slot));
          self.spi.borrow_mut().singleflight_join_cnt += 1;
          self.flight.wait(&flight_key).await;
          if let Some(slot_rc) = slot
            && let Some(outcome) = slot_rc.borrow().clone()
          {
            return outcome;
          }
          // Leader cancelled or dropped before publishing an outcome: re-compete cleanly.
        }
      }
    }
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
      self.spi.borrow_mut().admit_reject_cnt += 1;
      return Ok(AdmitDecision::Reject);
    }
    if !self.inner.admit_for_put(hio_key, data.len(), hio_hint) {
      self.spi.borrow_mut().admit_reject_cnt += 1;
      return Ok(AdmitDecision::Reject);
    }
    if let Some(retry_ms) = self.inner.try_throttle_for_put(data.len()) {
      return Ok(AdmitDecision::Throttled { retry_ms });
    }

    // Advance active flight generation only after bypass, admission, and
    // throttling checks pass so non-admitted puts never fence an active load.
    self.bump_active_flight_gen(key);
    let _ = self.inner.invalidate(hio_key);
    let bytes = CacheBytes::Aligned(Rc::new(data));
    self.inner.insert_admitted_bytes(hio_key, bytes, hio_hint);
    Ok(AdmitDecision::Admit)
  }

  fn invalidate(&self, key: SpiBlockKey) -> CacheResult<bool> {
    key.validate_block_len()?;
    self.bump_active_flight_gen(key);
    Ok(self.inner.invalidate(to_hio_key(key)))
  }

  fn stat(&self) -> CacheStat {
    let spi = self.spi.borrow();
    let hio = self.inner.stats();
    CacheStat {
      hits: spi.hits,
      misses: spi.misses,
      mem_byte: hio.mem_byte,
      disk_byte: self.inner.disk().live_bytes(),
      admit_reject_cnt: spi.admit_reject_cnt.saturating_add(hio.write_rejected),
      throttle_cnt: hio.write_throttled,
      evict_cnt: hio
        .mem_evicted
        .saturating_add(self.inner.disk().evicted_entry_cnt()),
      corrupt_cnt: hio.corrupt_cnt,
      singleflight_join_cnt: spi.singleflight_join_cnt,
    }
  }
}
