//! Small-to-medium object `blob_pack` helper aggregating needles over `PoolCluster` (`O10` + `O14`).

use anydb_spi_obj::{ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, RangeSpec};
use blob_pack::{
  MIN_ALIGN_SHIFT, PackBuilder, PackIndexRef, PackTrailer, TRAILER_LEN, decode_needle_record,
};

use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
};

/// Maximum single-item payload size targeted for `blob_pack` aggregation (1 MiB).
pub const MAX_PACKED_ITEM_BYTES: usize = 1024 * 1024;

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
    self.put_ec(pack_key, &pack_bytes, cond).await
  }

  /// Fetches a single `blob_id` needle from a packed EC object via bounded trailer + needle range reads.
  pub async fn get_ec_packed_needle(
    &self,
    pack_key: &ObjKey,
    blob_id: u64,
  ) -> PoolResult<Vec<u8>> {
    let meta = self.head_ec(pack_key).await?;
    if meta.size_byte < TRAILER_LEN as u64 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: TRAILER_LEN as u32,
        actual: meta.size_byte as u32,
      }));
    }
    let trailer_off = meta.size_byte - TRAILER_LEN as u64;
    let trailer_bytes = self
      .range_read_ec(
        pack_key,
        RangeSpec {
          off: trailer_off,
          len: TRAILER_LEN as u32,
        },
      )
      .await?;
    let trailer = PackTrailer::decode(&trailer_bytes)
      .map_err(|_| PoolErr::Obj(ObjErr::Corrupt { expected: 1, actual: 0 }))?;

    let idx_bytes = self
      .range_read_ec(
        pack_key,
        RangeSpec {
          off: trailer.index_offset,
          len: trailer.index_len as u32,
        },
      )
      .await?;
    let idx = PackIndexRef::from_parts(trailer, &idx_bytes)
      .map_err(|_| PoolErr::Obj(ObjErr::Corrupt { expected: 1, actual: 0 }))?;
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
    let payload = decode_needle_record(&needle_raw, blob_id, span.raw_len)
      .map_err(|e| match e {
        blob_pack::Error::BlobIdMismatch => PoolErr::Obj(ObjErr::NotFound),
        _ => PoolErr::Obj(ObjErr::Corrupt { expected: 1, actual: 0 }),
      })?;
    Ok(payload.to_vec())
  }
}
