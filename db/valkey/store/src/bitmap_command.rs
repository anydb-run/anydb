//! `SETBIT`, `GETBIT`, `BITCOUNT` and `BITPOS` over sparse 4 KiB chunks.
//!
//! The logical byte length lives in the metadata row, so indexing rules follow
//! Valkey's string bitmap exactly: bit zero is the most significant bit of the
//! first byte, negative indexes count backwards and an out-of-range read is a
//! zero bit. Only non-zero chunks are materialized.

use anydb_kv::KvClient;
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyStore, ValkeyType,
  bitmap::{
    BITMAP_CHUNK_BITS, BITMAP_CHUNK_BYTES, BITMAP_MAX_BITS, BitUnit, bitmap_bit_mask,
    bitmap_chunk_bit, bitmap_chunk_of, bitmap_count_chunk, bitmap_is_external,
    bitmap_set_chunk_bit,
  },
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SETBIT`: sets one bit and returns its previous value.
  pub async fn set_bit(&self, key: &[u8], offset: u64, value: bool) -> Result<bool> {
    if offset >= BITMAP_MAX_BITS {
      return Err(Error::BitOffset);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.bitmap_load_view(&view, key, &mut mutation_li).await?;
    let version = match &meta {
      Some(meta) => meta.version,
      None => self.next_version(None).await?,
    };
    let old_len = match &meta {
      Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
      None => 0,
    };
    let chunk_idx = bitmap_chunk_of(offset);
    let mut chunk = match self.bitmap_chunk_get(&view, version, chunk_idx).await? {
      Some(raw) => raw,
      None => vec![0_u8; BITMAP_CHUNK_BYTES],
    };
    let local = offset % BITMAP_CHUNK_BITS;
    let old = bitmap_chunk_bit(&chunk, local);
    bitmap_set_chunk_bit(&mut chunk, local, value);
    self.bitmap_push_chunk(version, chunk_idx, &chunk, &mut mutation_li);
    let needed = usize::try_from(offset / 8 + 1).map_err(|_| Error::BitOffset)?;
    let new_len = old_len.max(needed);
    let expire_at_ms = meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    self.bitmap_push_meta(key, version, new_len, expire_at_ms, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(old)
  }

  /// `GETBIT`: reads one bit, reporting zero outside the logical length.
  pub async fn get_bit(&self, key: &[u8], offset: u64) -> Result<bool> {
    if offset >= BITMAP_MAX_BITS {
      return Err(Error::BitOffset);
    }
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let meta = meta_li.pop().flatten();
    let out = match &meta {
      None => false,
      Some(meta) if meta.kind != ValkeyType::Bitmap => {
        let _ = self.purge_expired(&expired_li).await;
        return Err(Error::WrongType);
      }
      Some(meta) if !bitmap_is_external(meta) => {
        let _ = self.purge_expired(&expired_li).await;
        return Err(Error::CorruptMeta);
      }
      Some(meta) => {
        let len = u64::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if offset / 8 >= len {
          false
        } else {
          let chunk = self
            .bitmap_chunk_get(&view, meta.version, bitmap_chunk_of(offset))
            .await?;
          chunk.is_some_and(|raw| bitmap_chunk_bit(&raw, offset % BITMAP_CHUNK_BITS))
        }
      }
    };
    let _ = self.purge_expired(&expired_li).await;
    Ok(out)
  }

  /// `BITCOUNT`: counts set bits over an optional byte or bit range.
  pub async fn bit_count(
    &self,
    key: &[u8],
    range: Option<(i64, i64)>,
    unit: BitUnit,
  ) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(0);
    };
    if meta.kind != ValkeyType::Bitmap {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::WrongType);
    }
    if !bitmap_is_external(&meta) {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::CorruptMeta);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let out = match bitmap_range(len, range, unit) {
      None => 0,
      Some((first, last)) => {
        let chunk_li = self.bitmap_chunk_map(&view, meta.version).await?;
        bitmap_count_total(&chunk_li, first, last)
      }
    };
    let _ = self.purge_expired(&expired_li).await;
    Ok(out)
  }

  /// `BITPOS`: finds the first zero or one bit inside an optional range.
  pub async fn bit_pos(
    &self,
    key: &[u8],
    bit: bool,
    range: Option<(i64, i64)>,
    unit: BitUnit,
  ) -> Result<i64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(if bit { -1 } else { 0 });
    };
    if meta.kind != ValkeyType::Bitmap {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::WrongType);
    }
    if !bitmap_is_external(&meta) {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::CorruptMeta);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let implicit = range.is_none();
    let Some((first, last)) = bitmap_range(len, range, unit) else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(-1);
    };
    let chunk_li = self.bitmap_chunk_map(&view, meta.version).await?;
    let found = bitmap_scan_pos(&chunk_li, bit, first, last);
    let out = match found {
      Some(pos) => i64::try_from(pos).map_err(|_| Error::TooLarge)?,
      None if implicit && !bit => {
        i64::try_from(bitmap_total_bits(len)?).map_err(|_| Error::TooLarge)?
      }
      None => -1,
    };
    let _ = self.purge_expired(&expired_li).await;
    Ok(out)
  }
}

/// Normalizes an optional range into the inclusive total bit range.
fn bitmap_range(len: usize, range: Option<(i64, i64)>, unit: BitUnit) -> Option<(u64, u64)> {
  if len == 0 {
    return None;
  }
  let Some((start, end)) = range else {
    return Some((0, bitmap_total_bits(len).ok()? - 1));
  };
  let total = match unit {
    BitUnit::Byte => u64::try_from(len).ok()?,
    BitUnit::Bit => bitmap_total_bits(len).ok()?,
  };
  let total = i64::try_from(total).ok()?;
  if start < 0 && end < 0 && start > end {
    return None;
  }
  let mut first = if start < 0 {
    total.saturating_add(start)
  } else {
    start
  };
  let mut last = if end < 0 {
    total.saturating_add(end)
  } else {
    end
  };
  first = first.max(0);
  last = last.max(0).min(total - 1);
  if first >= total || first > last {
    return None;
  }
  let first = u64::try_from(first).ok()?;
  let last = u64::try_from(last).ok()?;
  match unit {
    BitUnit::Byte => Some((first * 8, last * 8 + 7)),
    BitUnit::Bit => Some((first, last)),
  }
}

/// Total number of bits of one logical bitmap length.
fn bitmap_total_bits(len: usize) -> Result<u64> {
  u64::try_from(len)
    .map_err(|_| Error::TooLarge)?
    .checked_mul(8)
    .ok_or(Error::TooLarge)
}

/// Counts set bits across the inclusive total bit range.
fn bitmap_count_total(chunk_li: &HashMap<u32, Vec<u8>>, first: u64, last: u64) -> u64 {
  let first_chunk = (first / BITMAP_CHUNK_BITS) as u32;
  let last_chunk = (last / BITMAP_CHUNK_BITS) as u32;
  let mut total = 0_u64;
  for chunk in first_chunk..=last_chunk {
    let Some(value) = chunk_li.get(&chunk) else {
      continue;
    };
    let base = u64::from(chunk) * BITMAP_CHUNK_BITS;
    let local_first = first.saturating_sub(base);
    let local_last = (last - base).min(BITMAP_CHUNK_BITS - 1);
    total += bitmap_count_chunk(value, local_first, local_last);
  }
  total
}

/// Finds the first requested bit across the inclusive total bit range.
fn bitmap_scan_pos(
  chunk_li: &HashMap<u32, Vec<u8>>,
  bit: bool,
  first: u64,
  last: u64,
) -> Option<u64> {
  let first_chunk = (first / BITMAP_CHUNK_BITS) as u32;
  let last_chunk = (last / BITMAP_CHUNK_BITS) as u32;
  for chunk in first_chunk..=last_chunk {
    let base = u64::from(chunk) * BITMAP_CHUNK_BITS;
    let local_first = first.saturating_sub(base);
    let local_last = (last - base).min(BITMAP_CHUNK_BITS - 1);
    let Some(value) = chunk_li.get(&chunk) else {
      if !bit {
        return Some(base + local_first);
      }
      continue;
    };
    let first_byte = (local_first / 8) as usize;
    let last_byte = (local_last / 8) as usize;
    for (pos, byte) in value
      .iter()
      .enumerate()
      .take(last_byte + 1)
      .skip(first_byte)
    {
      let lo = if pos == first_byte {
        (local_first % 8) as u32
      } else {
        0
      };
      let hi = if pos == last_byte {
        (local_last % 8) as u32
      } else {
        7
      };
      let mask = bitmap_bit_mask(lo, hi);
      let candidate = if bit { *byte & mask } else { !*byte & mask };
      if candidate != 0 {
        return Some(base + (pos as u64) * 8 + u64::from(candidate.leading_zeros()));
      }
    }
  }
  None
}
