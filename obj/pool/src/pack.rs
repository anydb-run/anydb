//! Small-to-medium object `blob_pack` aggregation, bounded range reads,
//! integrity scan, and compaction over `PoolCluster` (`O10` + `O14`).

use anydb_spi_obj::{ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, RangeSpec};
use blob_pack::{
  CompactionPicker, CompactionPolicy, MIN_ALIGN_SHIFT, NeedleSpan, PackBuilder, PackIndexRef,
  PackStat, PackTrailer, PackView, TRAILER_LEN, decode_needle_record,
};
use ihash::{HashSet, HashSetExt};

use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::{CONCURRENT_BATCH_MAX, join_boxed_concurrent},
  io::ReadTarget,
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
  ) -> PoolResult<(ReadTarget<B>, PackTrailer, Vec<u8>)> {
    const fn sat_u32(v: u64) -> u32 {
      if v > u32::MAX as u64 {
        u32::MAX
      } else {
        v as u32
      }
    }
    let target = self.resolve_for_read(pack_key).await?;
    let trailer_len_u32 = u32::try_from(TRAILER_LEN).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })
    })?;
    if target.loc.orig_len < TRAILER_LEN as u64 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: trailer_len_u32,
        actual: sat_u32(target.loc.orig_len),
      }));
    }
    let trailer_off = target.loc.orig_len - TRAILER_LEN as u64;
    let trailer_bytes = self
      .range_read_pinned(
        pack_key,
        &target,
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
    let Some(raw_index_len) = trailer_off.checked_sub(trailer.index_offset) else {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: sat_u32(trailer_off),
        actual: sat_u32(trailer.index_offset),
      }));
    };
    if raw_index_len == 0 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      }));
    }
    let index_len = u32::try_from(raw_index_len).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })
    })?;

    let idx_bytes = self
      .range_read_pinned(
        pack_key,
        &target,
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
    Ok((target, trailer, idx_bytes))
  }

  /// Fetches a single `blob_id` needle from a packed EC object via bounded trailer + needle range reads.
  pub async fn get_ec_packed_needle(&self, pack_key: &ObjKey, blob_id: u64) -> PoolResult<Vec<u8>> {
    let (target, trailer, idx_bytes) = self.fetch_pack_trailer_and_index(pack_key).await?;
    self
      .read_needle_with_index(pack_key, &target, blob_id, trailer, &idx_bytes)
      .await
  }

  async fn read_needle_with_index(
    &self,
    pack_key: &ObjKey,
    target: &ReadTarget<B>,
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
      .read_needle_with_parsed_index(pack_key, target, blob_id, &idx)
      .await
  }

  async fn read_needle_with_parsed_index(
    &self,
    pack_key: &ObjKey,
    target: &ReadTarget<B>,
    blob_id: u64,
    idx: &PackIndexRef<'_>,
  ) -> PoolResult<Vec<u8>> {
    let span = idx.locate(blob_id).ok_or(PoolErr::Obj(ObjErr::NotFound))?;

    let needle_raw = self
      .range_read_pinned(
        pack_key,
        target,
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

    let (target, trailer, idx_bytes) = self.fetch_pack_trailer_and_index(old_pack_key).await?;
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
          .map(|&id| self.read_needle_with_parsed_index(old_pack_key, &target, id, &idx)),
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
