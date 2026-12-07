//! `BITFIELD` and `BITFIELD_RO` over sparse bitmap chunks.
//!
//! Operands are applied sequentially, so a later `GET` observes the writes of
//! earlier operands in the same call. Signed `i1..=i64` and unsigned
//! `u1..=u63` fields support `WRAP`, `SAT` and `FAIL` overflow policies. A
//! write operand grows the logical bitmap to the end of its field even when
//! the write itself fails, matching Valkey's growth before execution.

use anydb_kv::KvClient;
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyStore,
  bitmap::{
    BITMAP_CHUNK_BITS, BITMAP_CHUNK_BYTES, BitFieldOp, BitFieldType, BitOverflow, bitmap_chunk_bit,
    bitmap_set_chunk_bit,
  },
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `BITFIELD`: reads and writes fields and returns one result per operand.
  pub async fn bit_field(&self, key: &[u8], op_li: &[BitFieldOp]) -> Result<Vec<Option<i64>>> {
    self.bit_field_inner(key, op_li, false).await
  }

  /// `BITFIELD_RO`: read-only form that rejects write operands.
  pub async fn bit_field_ro(&self, key: &[u8], op_li: &[BitFieldOp]) -> Result<Vec<Option<i64>>> {
    self.bit_field_inner(key, op_li, true).await
  }

  async fn bit_field_inner(
    &self,
    key: &[u8],
    op_li: &[BitFieldOp],
    readonly: bool,
  ) -> Result<Vec<Option<i64>>> {
    if readonly && op_li.iter().any(|op| !op.is_read()) {
      return Err(Error::BadOption);
    }
    let mut highest_write = None;
    for op in op_li {
      if let Some(last) = op.last_bit()? {
        highest_write = Some(highest_write.map_or(last, |cur: u64| cur.max(last)));
      }
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.bitmap_load_view(&view, key, &mut mutation_li).await?;
    let mut chunk_li = match &meta {
      Some(meta) => self.bitmap_chunk_map(&view, meta.version).await?,
      None => HashMap::default(),
    };
    let mut touched = Vec::new();
    let mut out = Vec::with_capacity(op_li.len());
    for op in op_li {
      out.push(field_apply(&mut chunk_li, *op, &mut touched)?);
    }
    if let Some(last) = highest_write {
      let version = match &meta {
        Some(meta) => meta.version,
        None => self.next_version(None).await?,
      };
      let old_len = match &meta {
        Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
        None => 0,
      };
      let needed = usize::try_from(last / 8 + 1).map_err(|_| Error::BitOffset)?;
      let expire_at_ms = meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
      for chunk in touched {
        if let Some(value) = chunk_li.get(&chunk) {
          self.bitmap_push_chunk(version, chunk, value, &mut mutation_li);
        }
      }
      self.bitmap_push_meta(
        key,
        version,
        old_len.max(needed),
        expire_at_ms,
        &mut mutation_li,
      )?;
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }
}

/// Applies one operand to the mutable chunk map.
fn field_apply(
  chunk_li: &mut HashMap<u32, Vec<u8>>,
  op: BitFieldOp,
  touched: &mut Vec<u32>,
) -> Result<Option<i64>> {
  match op {
    BitFieldOp::Get { kind, offset } => {
      let start = offset.bit_offset(kind.width())?;
      let raw = field_read(chunk_li, start, kind.width());
      Ok(Some(field_decode(raw, kind)))
    }
    BitFieldOp::Set {
      kind,
      offset,
      value,
      overflow,
    } => {
      let start = offset.bit_offset(kind.width())?;
      let old = field_decode(field_read(chunk_li, start, kind.width()), kind);
      match field_set(value, kind, overflow) {
        Some(raw) => {
          field_write(chunk_li, start, kind.width(), raw, touched);
          Ok(Some(old))
        }
        None => Ok(None),
      }
    }
    BitFieldOp::IncrBy {
      kind,
      offset,
      increment,
      overflow,
    } => {
      let start = offset.bit_offset(kind.width())?;
      let current = field_decode(field_read(chunk_li, start, kind.width()), kind);
      match field_incr(current, increment, kind, overflow) {
        Some(raw) => {
          field_write(chunk_li, start, kind.width(), raw, touched);
          Ok(Some(field_decode(raw, kind)))
        }
        None => Ok(None),
      }
    }
  }
}

/// Reads one field as its unsigned bit pattern.
fn field_read(chunk_li: &HashMap<u32, Vec<u8>>, start: u64, width: u8) -> u64 {
  let mut raw = 0_u64;
  for step in 0..u64::from(width) {
    raw = (raw << 1) | u64::from(field_bit(chunk_li, start + step));
  }
  raw
}

/// Reads one absolute bit, treating a missing chunk as zeros.
fn field_bit(chunk_li: &HashMap<u32, Vec<u8>>, offset: u64) -> bool {
  let chunk = (offset / BITMAP_CHUNK_BITS) as u32;
  let local = offset % BITMAP_CHUNK_BITS;
  chunk_li
    .get(&chunk)
    .is_some_and(|raw| bitmap_chunk_bit(raw, local))
}

/// Writes one field bit pattern, tracking every touched chunk.
fn field_write(
  chunk_li: &mut HashMap<u32, Vec<u8>>,
  start: u64,
  width: u8,
  raw: u64,
  touched: &mut Vec<u32>,
) {
  let width = u64::from(width);
  for step in 0..width {
    let value = (raw >> (width - 1 - step)) & 1 != 0;
    let offset = start + step;
    let chunk = (offset / BITMAP_CHUNK_BITS) as u32;
    let entry = chunk_li
      .entry(chunk)
      .or_insert_with(|| vec![0_u8; BITMAP_CHUNK_BYTES]);
    bitmap_set_chunk_bit(entry, offset % BITMAP_CHUNK_BITS, value);
    if !touched.contains(&chunk) {
      touched.push(chunk);
    }
  }
}

/// Decodes an unsigned bit pattern into its signed or unsigned value.
fn field_decode(raw: u64, kind: BitFieldType) -> i64 {
  if !kind.signed() {
    return raw as i64;
  }
  if kind.width() == 64 || raw & (1_u64 << (kind.width() - 1)) == 0 {
    return raw as i64;
  }
  (raw | !kind.mask()) as i64
}

/// Encodes a `SET` value with the configured overflow policy.
fn field_set(value: i64, kind: BitFieldType, overflow: BitOverflow) -> Option<u64> {
  if kind.signed() {
    signed_incr(value, 0, kind, overflow)
  } else {
    unsigned_incr(value as u64, 0, kind, overflow)
  }
}

/// Applies one `INCRBY` with the configured overflow policy.
fn field_incr(
  current: i64,
  increment: i64,
  kind: BitFieldType,
  overflow: BitOverflow,
) -> Option<u64> {
  if kind.signed() {
    signed_incr(current, increment, kind, overflow)
  } else {
    unsigned_incr(current as u64, increment, kind, overflow)
  }
}

/// Applies one unsigned operation, returning its resulting bit pattern.
fn unsigned_incr(
  value: u64,
  increment: i64,
  kind: BitFieldType,
  overflow: BitOverflow,
) -> Option<u64> {
  let bits = kind.width();
  let max = kind.mask();
  let max_incr = max.wrapping_sub(value) as i64;
  let min_incr = 0_u64.wrapping_sub(value) as i64;
  let high = value > max || (increment > 0 && increment > max_incr);
  let low = increment < 0 && increment < min_incr;
  if high || low {
    return match overflow {
      BitOverflow::Wrap => {
        let mask = u64::MAX << bits;
        Some(value.wrapping_add(increment as u64) & !mask)
      }
      BitOverflow::Sat => Some(if high { max } else { 0 }),
      BitOverflow::Fail => None,
    };
  }
  Some(value.wrapping_add(increment as u64) & max)
}

/// Applies one signed operation, returning its resulting bit pattern.
fn signed_incr(
  value: i64,
  increment: i64,
  kind: BitFieldType,
  overflow: BitOverflow,
) -> Option<u64> {
  let bits = kind.width();
  let max = kind.max_value() as i64;
  let min = kind.min_value() as i64;
  let max_incr = (max as u64).wrapping_sub(value as u64) as i64;
  let min_incr = (min as u64).wrapping_sub(value as u64) as i64;
  let high = value > max
    || (bits != 64 && increment > max_incr)
    || (value >= 0 && increment > 0 && increment > max_incr);
  let low = value < min
    || (bits != 64 && increment < min_incr)
    || (value < 0 && increment < 0 && increment < min_incr);
  if high || low {
    return match overflow {
      BitOverflow::Wrap => Some(signed_wrap(value, increment, bits)),
      BitOverflow::Sat => {
        let bound = if high { max } else { min };
        Some(bound as u64 & kind.mask())
      }
      BitOverflow::Fail => None,
    };
  }
  Some(value.wrapping_add(increment) as u64 & kind.mask())
}

/// Wraps a signed addition into the operand width.
fn signed_wrap(value: i64, increment: i64, bits: u8) -> u64 {
  let sum = (value as u64).wrapping_add(increment as u64);
  if bits == 64 {
    return sum;
  }
  let msb = 1_u64 << (bits - 1);
  let mask = u64::MAX << bits;
  if sum & msb != 0 {
    sum | mask
  } else {
    sum & !mask
  }
}
