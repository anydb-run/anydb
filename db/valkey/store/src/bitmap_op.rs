//! `BITOP` over sparse 4 KiB bitmap chunks.
//!
//! Sources are read before the destination is replaced, so `BITOP ... dst dst
//! other` keeps working. The result length is the longest source length in
//! bytes; missing bytes read as zero and missing sources count as empty. A
//! non-bitmap destination is overwritten, while a non-bitmap source is a
//! `WRONGTYPE` error. Only chunk rows that can produce a non-zero result are
//! scanned, so a high bit offset costs one chunk instead of the whole span.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  bitmap::{BITMAP_CHUNK_BYTES, BITMAP_ENC_EXTERNAL, BitOp, bitmap_chunk_key, bitmap_chunk_zero},
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `BITOP`: combines sources into `dst` and returns its byte length.
  pub async fn bit_op(&self, op: BitOp, dst: &[u8], src_li: &[Vec<u8>]) -> Result<u64> {
    if src_li.is_empty() || (op == BitOp::Not && src_li.len() != 1) {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let dst_meta = self
      .bitmap_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    let mut src_chunk_li = Vec::with_capacity(src_li.len());
    let mut max_len = 0_usize;
    for src in src_li {
      match self.bitmap_load_view(&view, src, &mut mutation_li).await? {
        Some(meta) => {
          let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
          max_len = max_len.max(len);
          src_chunk_li.push(self.bitmap_chunk_map(&view, meta.version).await?);
        }
        None => src_chunk_li.push(HashMap::with_capacity(0)),
      }
    }
    if max_len == 0 {
      if let Some(meta) = &dst_meta {
        self.push_drop(dst, meta, &mut mutation_li)?;
      }
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    }
    let version = self.next_version(dst_meta.as_ref()).await?;
    let chunk_cnt = max_len.div_ceil(BITMAP_CHUNK_BYTES);
    let chunk_li = bitmap_chunk_li(&src_chunk_li, op, chunk_cnt)?;
    let mut scratch = vec![0_u8; BITMAP_CHUNK_BYTES];
    for chunk_idx in chunk_li {
      let offset = usize::try_from(chunk_idx)
        .map_err(|_| Error::TooLarge)?
        .checked_mul(BITMAP_CHUNK_BYTES)
        .ok_or(Error::TooLarge)?;
      let limit = max_len.saturating_sub(offset).min(BITMAP_CHUNK_BYTES);
      if limit == 0 {
        continue;
      }
      bitmap_combine_into(&mut scratch, &src_chunk_li, op, chunk_idx, limit);
      if bitmap_chunk_zero(&scratch) {
        continue;
      }
      let key = bitmap_chunk_key(self.tenant_id, self.db_id, version, chunk_idx);
      mutation_li.push(MutationEntry::put(&key, &scratch));
    }
    let meta = ValkeyMeta {
      kind: ValkeyType::Bitmap,
      version,
      expire_at_ms: 0,
      encoding: BITMAP_ENC_EXTERNAL,
      len_mode: 0,
      exact_len: i64::try_from(max_len).map_err(|_| Error::TooLarge)?,
      ext_header: Vec::new(),
    };
    self.push_meta(dst, &meta, &mut mutation_li)?;
    if let Some(old) = &dst_meta {
      self.push_gc(old, &mut mutation_li)?;
    }
    self.finish_txn(txn, mutation_li).await?;
    u64::try_from(max_len).map_err(|_| Error::TooLarge)
  }
}

/// Chunk indexes that may produce a non-zero output chunk.
///
/// `AND` only keeps chunks present in every source; `OR` and `XOR` keep the
/// union of populated chunks. `NOT` complements absent chunks into all-ones
/// bytes, so it still walks the whole logical range.
fn bitmap_chunk_li(
  src_chunk_li: &[HashMap<u32, Vec<u8>>],
  op: BitOp,
  chunk_cnt: usize,
) -> Result<Vec<u32>> {
  let chunk_cnt = u32::try_from(chunk_cnt).map_err(|_| Error::TooLarge)?;
  if op == BitOp::Not {
    return Ok((0..chunk_cnt).collect());
  }
  let mut chunk_li: Vec<u32> = src_chunk_li
    .iter()
    .flat_map(|src| src.keys().copied())
    .filter(|chunk| *chunk < chunk_cnt)
    .collect();
  chunk_li.sort_unstable();
  chunk_li.dedup();
  if op == BitOp::And {
    chunk_li.retain(|chunk| src_chunk_li.iter().all(|src| src.contains_key(chunk)));
  }
  Ok(chunk_li)
}

/// Combines one output chunk from every source into a reusable buffer.
fn bitmap_combine_into(
  out: &mut [u8],
  src_chunk_li: &[HashMap<u32, Vec<u8>>],
  op: BitOp,
  chunk: u32,
  limit: usize,
) {
  out.fill(0);
  for (pos, byte) in out.iter_mut().enumerate().take(limit) {
    let mut value = if op == BitOp::And { 0xFF } else { 0 };
    for chunk_li in src_chunk_li {
      let src = chunk_li
        .get(&chunk)
        .and_then(|raw| raw.get(pos))
        .copied()
        .unwrap_or(0);
      match op {
        BitOp::And => value &= src,
        BitOp::Or => value |= src,
        BitOp::Xor => value ^= src,
        BitOp::Not => {
          value = !src;
          break;
        }
      }
    }
    *byte = value;
  }
}
