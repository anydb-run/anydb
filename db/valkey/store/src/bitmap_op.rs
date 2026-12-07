//! `BITOP` over sparse 4 KiB bitmap chunks.
//!
//! Sources are read before the destination is replaced, so `BITOP ... dst dst
//! other` keeps working. The result length is the longest source length in
//! bytes; missing bytes read as zero and missing sources count as empty. A
//! non-bitmap destination is overwritten, while a non-bitmap source is a
//! `WRONGTYPE` error.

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
    for chunk_idx in 0..chunk_cnt {
      let chunk_idx = u32::try_from(chunk_idx).map_err(|_| Error::TooLarge)?;
      let offset = usize::try_from(chunk_idx).map_err(|_| Error::TooLarge)? * BITMAP_CHUNK_BYTES;
      let limit = (max_len - offset).min(BITMAP_CHUNK_BYTES);
      let output = bitmap_combine(&src_chunk_li, op, chunk_idx, limit);
      if bitmap_chunk_zero(&output) {
        continue;
      }
      let key = bitmap_chunk_key(self.tenant_id, self.db_id, version, chunk_idx);
      mutation_li.push(MutationEntry::put(&key, &output));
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

/// Combines one output chunk from every source chunk map.
fn bitmap_combine(
  src_chunk_li: &[HashMap<u32, Vec<u8>>],
  op: BitOp,
  chunk: u32,
  limit: usize,
) -> Vec<u8> {
  let mut out = vec![0_u8; BITMAP_CHUNK_BYTES];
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
  out
}
