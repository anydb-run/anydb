//! Test-only SST fixture decoder backed by `anydb_kv_format` zero-copy block cursors.

use anydb_kv_format::{DataBlock, EntryKind, FOOTER_LEN, SstFooter, SstIndexRef};
use anydb_spi_compact::{CompactErr, CompactResult};

/// Decoded SST entry yielded by [`decode_sst`] for test verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedSstEntry {
  /// User key bytes.
  pub key: Vec<u8>,
  /// Value bytes, or `None` for a deletion tombstone.
  pub value: Option<Vec<u8>>,
}

/// Decodes and validates an `anydb_kv_format` SST payload into sorted [`DecodedSstEntry`] records.
pub fn decode_sst(raw: &[u8]) -> CompactResult<Vec<DecodedSstEntry>> {
  if raw.len() < FOOTER_LEN {
    return Err(CompactErr::CorruptFormat);
  }
  let footer =
    SstFooter::decode(&raw[raw.len() - FOOTER_LEN..]).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_start = usize::try_from(footer.index_off).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_end = idx_start
    .checked_add(footer.index_len as usize)
    .ok_or(CompactErr::CorruptFormat)?;
  let index_bytes = raw
    .get(idx_start..idx_end)
    .ok_or(CompactErr::CorruptFormat)?;
  let index = SstIndexRef::decode_checked(index_bytes).map_err(|_| CompactErr::CorruptFormat)?;

  let mut block_handles = Vec::new();
  if index.is_partitioned() {
    let mut top_cur = index.cursor();
    while top_cur.valid() {
      let (_, part_handle) = top_cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
      let ps = usize::try_from(part_handle.off).map_err(|_| CompactErr::CorruptFormat)?;
      let pe = ps
        .checked_add(part_handle.len as usize)
        .ok_or(CompactErr::CorruptFormat)?;
      let part_bytes = raw.get(ps..pe).ok_or(CompactErr::CorruptFormat)?;
      let part_idx =
        SstIndexRef::decode_checked(part_bytes).map_err(|_| CompactErr::CorruptFormat)?;
      let mut leaf_cur = part_idx.cursor();
      while leaf_cur.valid() {
        let (_, handle) = leaf_cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
        block_handles.push(handle);
        if !leaf_cur.advance() {
          break;
        }
      }
      if !top_cur.advance() {
        break;
      }
    }
  } else {
    let mut cur = index.cursor();
    while cur.valid() {
      let (_, handle) = cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
      block_handles.push(handle);
      if !cur.advance() {
        break;
      }
    }
  }

  let mut out = Vec::new();
  for handle in block_handles {
    let blk_start = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
    let blk_end = blk_start
      .checked_add(handle.len as usize)
      .ok_or(CompactErr::CorruptFormat)?;
    let blk_raw = raw
      .get(blk_start..blk_end)
      .ok_or(CompactErr::CorruptFormat)?;
    let block = DataBlock::decode(blk_raw).map_err(|_| CompactErr::CorruptFormat)?;
    let mut cursor = block.cursor();
    while cursor.valid() {
      let (key, kind, val) = cursor.entry().map_err(|_| CompactErr::CorruptFormat)?;
      let value = match kind {
        EntryKind::Put => Some(val.to_vec()),
        EntryKind::Delete => None,
      };
      out.push(DecodedSstEntry {
        key: key.to_vec(),
        value,
      });
      if !cursor.advance() {
        break;
      }
    }
  }
  Ok(out)
}
