//! Small-to-medium object `blob_pack` aggregation, bounded range reads,
//! integrity scan, and compaction over `PoolCluster` (`O10` + `O14`).

mod extra;

use anydb_spi_obj::{
  CodecKind, ObjErr, ObjKey, ObjMeta, ObjStore, ObjStreamStore, PackWriteItem, PutCond, RangeSpec,
};
use blob_pack::{
  Error as PackError, MIN_ALIGN_SHIFT, NEEDLE_HDR_LEN, NeedleSpan, PackIndexBuilder, PackIndexRef,
  PackTrailer, TRAILER_LEN, decode_needle_record, encode_needle_header, padded_needle_len,
};

use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  io::{
    PreencodedPackCommit, ReadTarget, ShardSliceEncoder, UnaryPackChunkWriter,
    shard_len_within_small_limit,
  },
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

/// Exact physical needle coordinates inside a sealed `BlobPack` volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackedNeedleRef {
  /// Logical blob identifier hashed into the pack's index.
  pub blob_id: u64,
  /// Immutable pack volume identifier.
  pub pack_id: u64,
  /// Byte offset of the needle header (`NEEDLE_HDR_LEN + payload`) inside the pack volume.
  pub offset: u64,
  /// Unpadded logical payload length in bytes.
  pub len: u32,
}

/// Sealed `BlobPack` volume metadata paired with exact per-needle locators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackedSealMeta {
  /// Committed EC pool metadata of the sealed pack volume object.
  pub meta: ObjMeta,
  /// Immutable pack volume identifier.
  pub pack_id: u64,
  /// Total logical payload bytes across all needles in this pack.
  pub live_bytes: u64,
  /// Exact `(blob_id, pack_id, offset, len)` locators in append order.
  pub needles: Vec<PackedNeedleRef>,
}

fn pack_err(err: PackError) -> PoolErr {
  PoolErr::Obj(ObjErr::Backend(Box::from(err.to_string())))
}

const fn corrupt_err() -> PoolErr {
  PoolErr::Obj(ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })
}

pub(super) const PACK_ZERO_PAD: [u8; 64] = [0_u8; 64];

/// Pool-side wrapper adding item size limits and `PackedNeedleRef` bookkeeping to
/// [`PackIndexBuilder`].
pub(super) struct PoolPackIndex {
  pack_id: u64,
  idx: PackIndexBuilder,
  needles: Vec<PackedNeedleRef>,
}

impl PoolPackIndex {
  pub(super) fn with_capacity(pack_id: u64, cap: usize) -> PoolResult<Self> {
    let idx = PackIndexBuilder::with_capacity(pack_id, MIN_ALIGN_SHIFT, cap).map_err(pack_err)?;
    Ok(Self {
      pack_id,
      idx,
      needles: Vec::with_capacity(cap),
    })
  }

  pub(super) fn record_needle_len(
    &mut self,
    blob_id: u64,
    payload_len: usize,
  ) -> PoolResult<usize> {
    if payload_len > MAX_PACKED_ITEM_BYTES {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: MAX_PACKED_ITEM_BYTES,
        actual: payload_len,
      }));
    }
    let placement = self.idx.push_len(blob_id, payload_len).map_err(pack_err)?;
    self.needles.push(PackedNeedleRef {
      blob_id,
      pack_id: self.pack_id,
      offset: placement.offset,
      len: placement.raw_len,
    });
    Ok(placement.pad_len)
  }

  pub(super) fn finish_footer(self) -> PoolResult<(Vec<u8>, u64, Vec<PackedNeedleRef>)> {
    let footer = self.idx.finish().map_err(pack_err)?;
    Ok((footer.footer, footer.live_bytes, self.needles))
  }
}

/// Plans a packed volume's trailing footer and exact byte length without copying needle payloads.
fn plan_pack_from_lens(
  pack_id: u64,
  items: impl Iterator<Item = (u64, usize)>,
) -> PoolResult<(Vec<u8>, u64, Vec<PackedNeedleRef>, u64)> {
  let (lower, _) = items.size_hint();
  let mut idx = PoolPackIndex::with_capacity(pack_id, lower)?;
  for (blob_id, len) in items {
    let _ = idx.record_needle_len(blob_id, len)?;
  }
  let body_bytes = idx.idx.body_bytes();
  let (footer, live_bytes, needles) = idx.finish_footer()?;
  let total_bytes = body_bytes
    .checked_add(footer.len() as u64)
    .ok_or_else(|| pack_err(PackError::LimitExceeded))?;
  Ok((footer, live_bytes, needles, total_bytes))
}

struct CompactMeta {
  expected_ver: u64,
  old_needle_bytes: u64,
  migrated_bytes: u64,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Packs `items` (`(blob_id, bytes)`) via `blob_pack` and stores the aligned pack under `pack_key`.
  pub async fn put_ec_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[(u64, &[u8])],
    cond: PutCond,
  ) -> PoolResult<ObjMeta>
  where
    B: ObjStreamStore + 'static,
    M: 'static,
  {
    self
      .put_ec_packed_batch_with_refs(pack_key, pack_id, items, cond)
      .await
      .map(|sealed| sealed.meta)
  }

  /// Packs `items` (`(blob_id, bytes)`) via `blob_pack`, stores the aligned pack under `pack_key`,
  /// and returns exact per-needle `(blob_id, pack_id, offset, len)` coordinates.
  pub async fn put_ec_packed_batch_with_refs(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[(u64, &[u8])],
    mut cond: PutCond,
  ) -> PoolResult<PackedSealMeta>
  where
    B: ObjStreamStore + 'static,
    M: 'static,
  {
    let (footer, live_bytes, needles, total_bytes) =
      plan_pack_from_lens(pack_id, items.iter().map(|(id, data)| (*id, data.len())))?;
    let total_usize = usize::try_from(total_bytes).map_err(|_| {
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: usize::MAX,
      })
    })?;
    if total_bytes > u64::from(u32::MAX) {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: total_usize,
      }));
    }
    // Packed volumes must remain uncompressed (`Raw`) so needle lookups hit `range_read_single_raw`
    // without fetching or decompressing the whole pack.
    cond.codec = CodecKind::Raw;
    let prep = self.prepare_cas_write(pack_key, &cond, None).await?;
    let meta = if shard_len_within_small_limit(&prep.target.codec, total_usize) {
      let (alg, shard_pool) = {
        let st = self.state.borrow();
        (st.cfg.checksum_alg, st.shard_pool.clone())
      };
      let mut enc = ShardSliceEncoder::new(&prep.target.codec, total_usize, alg, &shard_pool)?;
      for &(blob_id, payload) in items {
        let (hdr, raw_len) = encode_needle_header(blob_id, payload).map_err(pack_err)?;
        let (_, pad_len) = padded_needle_len(raw_len, MIN_ALIGN_SHIFT).map_err(pack_err)?;
        enc.push(&hdr)?;
        enc.push(payload)?;
        if pad_len > 0 {
          enc.push(&PACK_ZERO_PAD[..pad_len])?;
        }
      }
      enc.push(&footer)?;
      let (checksum, stored_crc32c, content_digest, shard_slab) = enc.finish()?;
      self
        .write_preencoded_pack_shards(
          pack_key,
          cond,
          prep,
          PreencodedPackCommit {
            orig_len: total_bytes,
            needle_bytes: live_bytes,
            checksum,
            stored_crc32c,
            content_digest,
            shard_slab,
          },
        )
        .await?
    } else {
      let footer_ref = &footer;
      self
        .run_packed_stream_commit_prepared(pack_key, cond, prep, 0, |mut sink| async move {
          for &(blob_id, payload) in items {
            let (hdr, raw_len) = encode_needle_header(blob_id, payload).map_err(pack_err)?;
            let (_, pad_len) = padded_needle_len(raw_len, MIN_ALIGN_SHIFT).map_err(pack_err)?;
            sink.write_all(&hdr).await?;
            sink.write_all(payload).await?;
            if pad_len > 0 {
              sink.write_all(&PACK_ZERO_PAD[..pad_len]).await?;
            }
          }
          sink.write_all(footer_ref).await?;
          Ok((sink, live_bytes, ()))
        })
        .await?
        .0
    };
    Ok(PackedSealMeta {
      meta,
      pack_id,
      live_bytes,
      needles,
    })
  }

  /// Packs `items` using unary `ObjStore::put` shards so `ObjStore::put_packed_batch`
  /// works on any `B: ObjStore` without requiring `ObjStreamStore`.
  pub(crate) async fn put_ec_packed_batch_with_refs_obj(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    mut cond: PutCond,
  ) -> PoolResult<PackedSealMeta>
  where
    B: 'static,
    M: 'static,
  {
    let (footer, live_bytes, needles, _) =
      plan_pack_from_lens(pack_id, items.iter().map(|it| (it.blob_id, it.data.len())))?;
    cond.codec = CodecKind::Raw;
    let prep = self.prepare_cas_write(pack_key, &cond, None).await?;
    let alg = self.state.borrow().cfg.checksum_alg;
    let mut writer = UnaryPackChunkWriter::new(pack_key, prep, cond, alg);

    let stream_res: PoolResult<()> = async {
      for it in items {
        let (hdr, raw_len) = encode_needle_header(it.blob_id, it.data).map_err(pack_err)?;
        let (_, pad_len) = padded_needle_len(raw_len, MIN_ALIGN_SHIFT).map_err(pack_err)?;
        writer.write_all(self, &hdr).await?;
        writer.write_all(self, it.data).await?;
        if pad_len > 0 {
          writer.write_all(self, &PACK_ZERO_PAD[..pad_len]).await?;
        }
      }
      writer.write_all(self, &footer).await?;
      Ok(())
    }
    .await;

    if let Err(err) = stream_res {
      return Err(writer.abort_with_gc(self, err).await);
    }
    let meta = writer.finish_and_commit(self, live_bytes).await?;
    Ok(PackedSealMeta {
      meta,
      pack_id,
      live_bytes,
      needles,
    })
  }

  pub(crate) async fn fetch_pack_trailer_and_index(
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
    let trailer = PackTrailer::decode(&trailer_bytes).map_err(|_| corrupt_err())?;
    let Some(raw_index_len) = trailer_off.checked_sub(trailer.index_offset) else {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: sat_u32(trailer_off),
        actual: sat_u32(trailer.index_offset),
      }));
    };
    if raw_index_len == 0 {
      return Err(corrupt_err());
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
    let _ = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| corrupt_err())?;
    Ok((target, trailer, idx_bytes))
  }

  /// Sums authoritative raw needle payload bytes from a surviving pack volume's trailer index.
  pub(crate) async fn packed_index_needle_bytes(&self, pack_key: &ObjKey) -> PoolResult<u64> {
    let (_target, trailer, idx_bytes) = self.fetch_pack_trailer_and_index(pack_key).await?;
    let idx = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| corrupt_err())?;
    let mut total = 0_u64;
    for phys_idx in 0..idx.len() {
      let span = idx.span_at_phys(phys_idx).ok_or_else(corrupt_err)?;
      total = total.saturating_add(u64::from(span.raw_len));
    }
    Ok(total)
  }

  /// Fetches a single `blob_id` needle from a packed EC object via bounded trailer + needle range reads.
  pub async fn get_ec_packed_needle(&self, pack_key: &ObjKey, blob_id: u64) -> PoolResult<Vec<u8>> {
    let (target, trailer, idx_bytes) = self.fetch_pack_trailer_and_index(pack_key).await?;
    self
      .read_needle_with_index(pack_key, &target, blob_id, trailer, &idx_bytes)
      .await
  }

  /// Fetches a single needle using a cached [`PackedNeedleRef`] in one shard range read,
  /// skipping trailer/index reads while still verifying full-needle CRC32C and identity.
  pub async fn get_ec_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> PoolResult<Vec<u8>> {
    if needle.len as usize > MAX_PACKED_ITEM_BYTES {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: MAX_PACKED_ITEM_BYTES,
        actual: needle.len as usize,
      }));
    }
    let hdr_len = u32::try_from(NEEDLE_HDR_LEN).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      })
    })?;
    let record_len = hdr_len
      .checked_add(needle.len)
      .ok_or(PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: needle.len,
      }))?;
    let target = self.resolve_for_read(pack_key).await?;
    let Some(record_end) = needle.offset.checked_add(u64::from(record_len)) else {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::MAX,
        actual: 0,
      }));
    };
    if record_end > target.loc.orig_len {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::try_from(target.loc.orig_len).unwrap_or(u32::MAX),
        actual: u32::try_from(record_end).unwrap_or(u32::MAX),
      }));
    }
    let needle_raw = self
      .range_read_pinned(
        pack_key,
        &target,
        RangeSpec {
          off: needle.offset,
          len: record_len,
        },
      )
      .await?;
    let payload =
      decode_needle_record(&needle_raw, needle.blob_id, needle.len).map_err(|e| match e {
        PackError::BlobIdMismatch => PoolErr::Obj(ObjErr::NotFound),
        _ => PoolErr::Obj(ObjErr::Corrupt {
          expected: 1,
          actual: 0,
        }),
      })?;
    Ok(payload.to_vec())
  }

  /// Reads a sub-range `[range.off, range.off + range.len)` from a packed needle by `blob_id`
  /// with full-needle CRC32C verification and zero whole-volume read amplification.
  pub async fn range_read_ec_packed_needle(
    &self,
    pack_key: &ObjKey,
    blob_id: u64,
    range: RangeSpec,
  ) -> PoolResult<Vec<u8>> {
    let payload = self.get_ec_packed_needle(pack_key, blob_id).await?;
    let (start, end) = range.resolve(payload.len() as u64)?;
    Ok(payload[start as usize..end as usize].to_vec())
  }

  /// Reads a sub-range `[range.off, range.off + range.len)` from a packed needle using its
  /// cached [`PackedNeedleRef`] in one shard range read plus full-needle CRC32C verification.
  pub async fn range_read_ec_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> PoolResult<Vec<u8>> {
    let (start, end) = range.resolve(u64::from(needle.len))?;
    let payload = self.get_ec_packed_needle_at(pack_key, needle).await?;
    Ok(payload[start as usize..end as usize].to_vec())
  }

  async fn read_needle_with_index(
    &self,
    pack_key: &ObjKey,
    target: &ReadTarget<B>,
    blob_id: u64,
    trailer: PackTrailer,
    idx_bytes: &[u8],
  ) -> PoolResult<Vec<u8>> {
    let idx = PackIndexRef::from_parts(trailer, idx_bytes).map_err(|_| corrupt_err())?;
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
        PackError::BlobIdMismatch => PoolErr::Obj(ObjErr::NotFound),
        _ => corrupt_err(),
      })?;
    Ok(payload.to_vec())
  }

  /// Sequentially validates every needle in an immutable `BlobPack` volume.
  ///
  /// Only the trailing trailer/index and one bounded needle record are held in memory at a
  /// time, so verification never materializes the whole pack volume.
  pub async fn verify_packed_volume(&self, pack_key: &ObjKey) -> PoolResult<Vec<NeedleSpan>> {
    let (target, trailer, idx_bytes) = self.fetch_pack_trailer_and_index(pack_key).await?;
    let idx = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| corrupt_err())?;
    let entry_n = idx.len();
    let mut spans = Vec::with_capacity(entry_n);
    for phys_idx in 0..entry_n {
      let span = idx.span_at_phys(phys_idx).ok_or_else(corrupt_err)?;
      if span.raw_len as usize > MAX_PACKED_ITEM_BYTES {
        return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
          limit: MAX_PACKED_ITEM_BYTES,
          actual: span.raw_len as usize,
        }));
      }
      let record = self
        .range_read_pinned(
          pack_key,
          &target,
          RangeSpec {
            off: span.offset,
            len: span.record_len,
          },
        )
        .await?;
      let id_bytes = record.get(..8).ok_or_else(corrupt_err)?;
      let blob_id = u64::from_le_bytes(id_bytes.try_into().map_err(|_| corrupt_err())?);
      decode_needle_record(&record, blob_id, span.raw_len).map_err(|_| corrupt_err())?;
      spans.push(span);
    }
    Ok(spans)
  }

  /// Rewrites `live_blob_ids` from `old_pack_key` into a fresh sealed pack `new_pack_key`,
  /// streaming each live needle into one `PackBuilder`. Only the source version read is
  /// retired, after the new pack is durable. The epoch fence covers both keys.
  ///
  /// A source conflict triggers best-effort removal of this output version only. Callers
  /// must reserve a fresh destination and reconcile any orphan after failure or cancellation
  /// using a version check. An ambiguous source delete may have committed.
  pub async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> PoolResult<Option<ObjMeta>>
  where
    B: ObjStreamStore + 'static,
    M: 'static,
  {
    self
      .compact_packed_volume_with_refs(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
      .await
      .map(|opt| opt.map(|sealed| sealed.meta))
  }

  /// Rewrites `live_blob_ids` from `old_pack_key` into `new_pack_key` and returns the
  /// compacted volume metadata along with exact updated needle locators.
  pub async fn compact_packed_volume_with_refs(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> PoolResult<Option<PackedSealMeta>>
  where
    B: ObjStreamStore + 'static,
    M: 'static,
  {
    self
      .compact_packed_volume_stream(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
      .await
  }
}
