//! Small-to-medium object `blob_pack` aggregation, bounded index cache,
//! integrity scan, and compaction over `PoolCluster` (`O10` + `O14`).

use std::collections::VecDeque;

use anydb_spi_obj::{ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, RangeSpec};
use blob_pack::{
  CompactionPicker, CompactionPolicy, MIN_ALIGN_SHIFT, NeedleSpan, PackBuilder, PackIndexRef,
  PackStat, PackTrailer, PackView, TRAILER_LEN, decode_needle_record,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::{CONCURRENT_BATCH_MAX, join_boxed_concurrent},
  types::MAX_INLINE_ITEM_BYTES,
};

/// Minimum single-item payload size targeted exclusively for `blob_pack` (> 16 KiB).
pub const MIN_PACKED_ITEM_BYTES: usize = MAX_INLINE_ITEM_BYTES + 1;
/// Maximum single-item payload size targeted for `blob_pack` aggregation (1 MiB).
pub const MAX_PACKED_ITEM_BYTES: usize = 1024 * 1024;
/// Default immutable pack volume sealing threshold (64 MiB).
pub const DEFAULT_PACK_TARGET_BYTES: usize = 64 * 1024 * 1024;
/// Upper immutable pack volume sealing threshold (256 MiB).
pub const MAX_PACK_TARGET_BYTES: usize = 256 * 1024 * 1024;

/// Per-core lockless aggregation buffer collecting `16 KiB ..= 1 MiB` needles into
/// an immutable `BlobPack` volume before sealing into `PoolCluster`.
pub struct PackAccumulator {
  pack_id: u64,
  target_pack_bytes: usize,
  builder: Option<PackBuilder>,
  needle_cnt: usize,
  live_bytes: u64,
  estimated_bytes: usize,
}

impl PackAccumulator {
  /// Creates an accumulator targeting `target_pack_bytes` (clamped at least `MAX_PACKED_ITEM_BYTES`).
  #[must_use]
  pub fn new(pack_id: u64, target_pack_bytes: usize) -> Self {
    Self {
      pack_id,
      target_pack_bytes: target_pack_bytes.clamp(MAX_PACKED_ITEM_BYTES, MAX_PACK_TARGET_BYTES),
      builder: None,
      needle_cnt: 0,
      live_bytes: 0,
      estimated_bytes: TRAILER_LEN,
    }
  }

  /// Current `pack_id` assigned to the open accumulator buffer.
  #[must_use]
  pub const fn pack_id(&self) -> u64 {
    self.pack_id
  }

  /// Number of buffered needles awaiting seal.
  #[must_use]
  pub const fn len(&self) -> usize {
    self.needle_cnt
  }

  /// Whether no needle is buffered.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.needle_cnt == 0
  }

  /// Estimated packed volume size in bytes.
  #[must_use]
  pub const fn estimated_bytes(&self) -> usize {
    self.estimated_bytes
  }

  /// Appends a `(blob_id, payload)` needle, returning `true` when `target_pack_bytes` is reached.
  pub fn push(&mut self, blob_id: u64, payload: &[u8]) -> PoolResult<bool> {
    if payload.len() > MAX_PACKED_ITEM_BYTES {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: MAX_PACKED_ITEM_BYTES,
        actual: payload.len(),
      }));
    }
    let builder = match self.builder.as_mut() {
      Some(b) => b,
      None => {
        let b = PackBuilder::new(self.pack_id, MIN_ALIGN_SHIFT)
          .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
        self.builder.insert(b)
      }
    };
    builder
      .push(blob_id, payload)
      .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
    self.needle_cnt = builder.len();
    self.live_bytes = self.live_bytes.saturating_add(payload.len() as u64);
    // Estimate sealed bytes directly from builder's aligned body plus index/trailer overhead (~24B/entry).
    self.estimated_bytes = builder
      .body_bytes()
      .saturating_add(TRAILER_LEN)
      .saturating_add(self.needle_cnt.saturating_mul(24).saturating_add(16));
    Ok(self.estimated_bytes >= self.target_pack_bytes)
  }

  /// Seals buffered needles into a `BlobPack` volume, writes it via `PoolCluster`, and resets state.
  pub async fn seal_into_pool<B: ObjStore + Clone, M: ObjStore + Clone>(
    &mut self,
    cluster: &PoolCluster<B, M>,
    pack_key: &ObjKey,
    next_pack_id: u64,
    cond: PutCond,
  ) -> PoolResult<Option<ObjMeta>> {
    let Some(builder) = self.builder.take() else {
      return Ok(None);
    };
    if builder.is_empty() {
      self.needle_cnt = 0;
      self.live_bytes = 0;
      self.estimated_bytes = TRAILER_LEN;
      return Ok(None);
    }
    let live_bytes = self.live_bytes;
    self.needle_cnt = 0;
    self.live_bytes = 0;
    self.estimated_bytes = TRAILER_LEN;
    let pack_bytes = builder
      .finish()
      .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
    let meta = cluster
      .put_ec_packed_raw(pack_key, &pack_bytes, cond, live_bytes)
      .await?;
    self.pack_id = next_pack_id;
    Ok(Some(meta))
  }
}

struct CachedPackIndex {
  trailer: PackTrailer,
  index_bytes: Vec<u8>,
  gen_id: u64,
}

/// Bounded-byte per-core cache of sealed `BlobPack` trailer and footer index bytes
/// with O(1) generation-stamped lazy eviction and invalidation.
pub struct PackIndexCache {
  max_bytes: usize,
  used_bytes: usize,
  next_gen: u64,
  order: VecDeque<(Box<str>, u64)>,
  entries: HashMap<Box<str>, CachedPackIndex>,
}

impl PackIndexCache {
  /// Creates an index cache bounded to `max_bytes`.
  #[must_use]
  pub fn new(max_bytes: usize) -> Self {
    Self {
      max_bytes,
      used_bytes: 0,
      next_gen: 0,
      order: VecDeque::new(),
      entries: HashMap::new(),
    }
  }

  /// Currently cached index bytes across all resident pack volumes.
  #[must_use]
  pub const fn used_bytes(&self) -> usize {
    self.used_bytes
  }

  /// Number of pack indexes currently cached.
  #[must_use]
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  /// Whether no pack index is cached.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  fn get(&self, key: &str) -> Option<(&PackTrailer, &[u8])> {
    self
      .entries
      .get(key)
      .map(|entry| (&entry.trailer, entry.index_bytes.as_slice()))
  }

  fn insert(&mut self, key: &str, trailer: PackTrailer, index_bytes: Vec<u8>) {
    let entry_bytes = TRAILER_LEN + index_bytes.len();
    if entry_bytes > self.max_bytes {
      return;
    }
    if let Some(old) = self.entries.remove(key) {
      self.used_bytes = self
        .used_bytes
        .saturating_sub(TRAILER_LEN + old.index_bytes.len());
    }
    while self.used_bytes.saturating_add(entry_bytes) > self.max_bytes {
      let Some((evict_key, evict_gen)) = self.order.pop_front() else {
        break;
      };
      if self
        .entries
        .get(evict_key.as_ref())
        .is_some_and(|e| e.gen_id == evict_gen)
        && let Some(old) = self.entries.remove(evict_key.as_ref())
      {
        self.used_bytes = self
          .used_bytes
          .saturating_sub(TRAILER_LEN + old.index_bytes.len());
      }
    }
    self.next_gen = self.next_gen.saturating_add(1);
    let gen_id = self.next_gen;
    let boxed: Box<str> = key.into();
    self.used_bytes = self.used_bytes.saturating_add(entry_bytes);
    self.order.push_back((boxed.clone(), gen_id));
    self.entries.insert(
      boxed,
      CachedPackIndex {
        trailer,
        index_bytes,
        gen_id,
      },
    );
    self.compact_order_if_bloated();
  }

  fn compact_order_if_bloated(&mut self) {
    let limit = self.entries.len().saturating_mul(2).max(256);
    if self.order.len() <= limit {
      return;
    }
    let mut live_order = VecDeque::with_capacity(self.entries.len());
    while let Some((k, g)) = self.order.pop_front() {
      if self.entries.get(k.as_ref()).is_some_and(|e| e.gen_id == g) {
        live_order.push_back((k, g));
      }
    }
    self.order = live_order;
  }

  /// Removes `pack_key` from the index cache in O(1) (e.g. after pack reclamation).
  pub fn invalidate(&mut self, pack_key: &str) -> bool {
    if let Some(old) = self.entries.remove(pack_key) {
      self.used_bytes = self
        .used_bytes
        .saturating_sub(TRAILER_LEN + old.index_bytes.len());
      true
    } else {
      false
    }
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Packs `items` (`(blob_id, bytes)`) via `blob_pack` and stores the aligned pack under `pack_key`.
  pub async fn put_ec_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[(u64, &[u8])],
    cond: PutCond,
  ) -> PoolResult<ObjMeta> {
    let mut builder = PackBuilder::new(pack_id, MIN_ALIGN_SHIFT)
      .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
    for &(blob_id, bytes) in items {
      if bytes.len() > MAX_PACKED_ITEM_BYTES {
        return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
          limit: MAX_PACKED_ITEM_BYTES,
          actual: bytes.len(),
        }));
      }
      builder
        .push(blob_id, bytes)
        .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
    }
    let pack_bytes = builder
      .finish()
      .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
    // Packed volumes must remain uncompressed (`Raw`) so needle lookups hit `range_read_single_raw`
    // without fetching or decompressing the whole pack.
    let live_bytes: u64 = items.iter().map(|(_, b)| b.len() as u64).sum();
    self
      .put_ec_packed_raw(pack_key, &pack_bytes, cond, live_bytes)
      .await
  }

  async fn fetch_pack_trailer_and_index(
    &self,
    pack_key: &ObjKey,
  ) -> PoolResult<(PackTrailer, Vec<u8>)> {
    let meta = self.head_ec(pack_key).await?;
    let trailer_len_u32 = u32::try_from(TRAILER_LEN).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })
    })?;
    if meta.size_byte < TRAILER_LEN as u64 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: trailer_len_u32,
        actual: u32::try_from(meta.size_byte).unwrap_or(u32::MAX),
      }));
    }
    let trailer_off = meta.size_byte - TRAILER_LEN as u64;
    let trailer_bytes = self
      .range_read_ec(
        pack_key,
        RangeSpec {
          off: trailer_off,
          len: trailer_len_u32,
        },
      )
      .await?;
    let trailer = PackTrailer::decode(&trailer_bytes).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })
    })?;
    let index_len = u32::try_from(trailer.index_len).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })
    })?;

    let idx_bytes = self
      .range_read_ec(
        pack_key,
        RangeSpec {
          off: trailer.index_offset,
          len: index_len,
        },
      )
      .await?;
    let _ = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })
    })?;
    Ok((trailer, idx_bytes))
  }

  /// Fetches a single `blob_id` needle from a packed EC object via bounded trailer + needle range reads.
  pub async fn get_ec_packed_needle(&self, pack_key: &ObjKey, blob_id: u64) -> PoolResult<Vec<u8>> {
    let (trailer, idx_bytes) = self.fetch_pack_trailer_and_index(pack_key).await?;
    self
      .read_needle_with_index(pack_key, blob_id, trailer, &idx_bytes)
      .await
  }

  /// Fetches a single `blob_id` needle using a bounded [`PackIndexCache`] so repeated
  /// reads on the same immutable pack issue only one range read for the target needle.
  pub async fn get_ec_packed_needle_cached(
    &self,
    cache: &mut PackIndexCache,
    pack_key: &ObjKey,
    blob_id: u64,
  ) -> PoolResult<Vec<u8>> {
    if let Some((trailer, idx_bytes)) = cache.get(pack_key.as_str()) {
      return self
        .read_needle_with_index(pack_key, blob_id, *trailer, idx_bytes)
        .await;
    }

    let (trailer, idx_bytes) = self.fetch_pack_trailer_and_index(pack_key).await?;
    let out = self
      .read_needle_with_index(pack_key, blob_id, trailer, &idx_bytes)
      .await?;
    cache.insert(pack_key.as_str(), trailer, idx_bytes);
    Ok(out)
  }

  async fn read_needle_with_index(
    &self,
    pack_key: &ObjKey,
    blob_id: u64,
    trailer: PackTrailer,
    idx_bytes: &[u8],
  ) -> PoolResult<Vec<u8>> {
    let idx = PackIndexRef::from_parts(trailer, idx_bytes).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })
    })?;
    self
      .read_needle_with_parsed_index(pack_key, blob_id, &idx)
      .await
  }

  async fn read_needle_with_parsed_index(
    &self,
    pack_key: &ObjKey,
    blob_id: u64,
    idx: &PackIndexRef<'_>,
  ) -> PoolResult<Vec<u8>> {
    let span = idx.locate(blob_id).ok_or(PoolErr::Obj(ObjErr::NotFound))?;

    let needle_raw = self
      .range_read_ec(
        pack_key,
        RangeSpec {
          off: span.offset,
          len: span.record_len,
        },
      )
      .await?;
    let payload =
      decode_needle_record(&needle_raw, blob_id, span.raw_len).map_err(|e| match e {
        blob_pack::Error::BlobIdMismatch => PoolErr::Obj(ObjErr::NotFound),
        _ => PoolErr::Obj(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        }),
      })?;
    Ok(payload.to_vec())
  }

  /// Sequentially validates every needle in an immutable `BlobPack` volume via `PackView::iter`.
  pub async fn verify_packed_volume(&self, pack_key: &ObjKey) -> PoolResult<Vec<NeedleSpan>> {
    let raw = self.get_ec(pack_key).await?;
    let view = PackView::from_bytes(&raw).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })
    })?;
    let entry_n = view.trailer().entry_n as usize;
    let mut spans = Vec::with_capacity(entry_n);
    for (idx, item) in view.iter().enumerate() {
      let (..) = item.map_err(|_| {
        PoolErr::Obj(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        })
      })?;
      let span = view
        .index()
        .span_at_phys(idx)
        .ok_or(PoolErr::Obj(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        }))?;
      spans.push(span);
    }
    Ok(spans)
  }

  /// Ranks low-survival pack volumes eligible for compaction using `blob_pack::CompactionPicker`.
  #[must_use]
  pub fn plan_pack_compaction(&self, stats: &[PackStat], policy: CompactionPolicy) -> Vec<u64> {
    CompactionPicker::pick(stats, policy)
  }

  /// Rewrites `live_blob_ids` from `old_pack_key` into a fresh sealed pack `new_pack_key`,
  /// streaming each live needle directly into one `PackBuilder`, and deletes `old_pack_key`
  /// only after the new pack is durable.
  pub async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> PoolResult<Option<ObjMeta>> {
    if old_pack_key == new_pack_key {
      return Err(PoolErr::Obj(ObjErr::InvalidArg(
        "compaction requires distinct old and new pack keys".into(),
      )));
    }

    let (trailer, idx_bytes) = self.fetch_pack_trailer_and_index(old_pack_key).await?;
    let idx = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })
    })?;
    let mut old_needle_bytes = 0_u64;
    for phys_idx in 0..idx.len() {
      let span = idx
        .span_at_phys(phys_idx)
        .ok_or(PoolErr::Obj(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        }))?;
      old_needle_bytes = old_needle_bytes.saturating_add(u64::from(span.raw_len));
    }

    let mut live_set = HashSet::with_capacity(live_blob_ids.len());
    for &id in live_blob_ids {
      if !live_set.insert(id) {
        return Err(PoolErr::Obj(ObjErr::InvalidArg(
          "duplicate blob id in compaction live set".into(),
        )));
      }
    }
    let mut builder = PackBuilder::new(new_pack_id, MIN_ALIGN_SHIFT)
      .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
    let mut migrated_bytes = 0_u64;
    for wave in live_blob_ids.chunks(CONCURRENT_BATCH_MAX) {
      let wave_results = join_boxed_concurrent(
        wave
          .iter()
          .map(|&id| self.read_needle_with_parsed_index(old_pack_key, id, &idx)),
      )
      .await;
      for (&id, res) in wave.iter().zip(wave_results) {
        let payload = res?;
        if payload.len() > MAX_PACKED_ITEM_BYTES {
          return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
            limit: MAX_PACKED_ITEM_BYTES,
            actual: payload.len(),
          }));
        }
        migrated_bytes = migrated_bytes.saturating_add(payload.len() as u64);
        builder
          .push(id, &payload)
          .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
      }
    }

    let out_meta = if builder.is_empty() {
      None
    } else {
      let pack_bytes = builder
        .finish()
        .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
      Some(
        self
          .put_ec_packed_raw(new_pack_key, &pack_bytes, cond, migrated_bytes)
          .await?,
      )
    };

    if self.delete_ec(old_pack_key).await? {
      self
        .state
        .borrow_mut()
        .absorb_reclaimed_pack_dead(old_needle_bytes.saturating_sub(migrated_bytes));
      self.flush_aux_if_dirty().await?;
    }
    Ok(out_meta)
  }
}
