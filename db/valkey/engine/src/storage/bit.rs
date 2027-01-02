//! Bitmap and bitfield command execution inside one transaction.
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, MAX_BULK_LEN};

use super::{
  Batch, Failure, INTEGER, Result, SYNTAX, TAG_STRING, count_reply, key, live_string, number, pack,
};
use crate::Access;

const MAX_BIT_LEN: u64 = (MAX_BULK_LEN as u64) * 8;

const BIT_OFFSET: Failure = Failure::Command("ERR bit offset is not an integer or out of range");
const BIT_VALUE: Failure = Failure::Command("ERR bit is not an integer or out of range");
const BITPOS_BIT: Failure = Failure::Command("ERR The bit argument must be 1 or 0.");
const BIT_TYPE: Failure = Failure::Command(
  "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.",
);
const BIT_OVERFLOW: Failure = Failure::Command("ERR Invalid OVERFLOW type specified");
const BITOP_NOT: Failure = Failure::Command("ERR BITOP NOT requires one and only one key");
const BITFIELD_RO_ERR: Failure =
  Failure::Command("ERR BITFIELD_RO only supports the GET subcommand");
const STRING_TOO_LARGE: Failure =
  Failure::Command("ERR string exceeds maximum allowed size (proto-max-bulk-len)");

#[derive(Clone, Copy)]
pub(super) enum BitCmd {
  GetBit,
  SetBit,
  BitCount,
  BitPos,
  BitOp,
  BitField,
  BitFieldRo,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BitUnit {
  Byte,
  Bit,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BitOp {
  And,
  Or,
  Xor,
  Not,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Overflow {
  Wrap,
  Sat,
  Fail,
}

#[derive(Clone, Copy)]
struct BitFieldType {
  signed: bool,
  bits: u8,
}

#[derive(Clone, Copy)]
enum BitFieldOp {
  Get {
    ty: BitFieldType,
    offset: u64,
  },
  Set {
    ty: BitFieldType,
    offset: u64,
    val: i64,
    overflow: Overflow,
  },
  IncrBy {
    ty: BitFieldType,
    offset: u64,
    incr: i64,
    overflow: Overflow,
  },
}

fn bit_offset(raw: &[u8], allow_hash: bool, bits: u8) -> Result<u64> {
  let (use_hash, digits) = if allow_hash && raw.len() > 1 && raw.first() == Some(&b'#') {
    (true, &raw[1..])
  } else {
    (false, raw)
  };
  let parsed = number::<i64>(digits).map_err(|_| BIT_OFFSET)?;
  if parsed < 0 {
    return Err(BIT_OFFSET);
  }
  let raw_offset = parsed as u64;
  let offset = if use_hash {
    raw_offset.checked_mul(u64::from(bits)).ok_or(BIT_OFFSET)?
  } else {
    raw_offset
  };
  if offset >= MAX_BIT_LEN {
    return Err(BIT_OFFSET);
  }
  Ok(offset)
}

fn check_bitfield_len(offset: u64, bits: u8) -> Result<usize> {
  let last_bit = offset
    .checked_add(u64::from(bits) - 1)
    .ok_or(STRING_TOO_LARGE)?;
  let need = last_bit / 8 + 1;
  if need > MAX_BULK_LEN as u64 {
    return Err(STRING_TOO_LARGE);
  }
  usize::try_from(need).map_err(|_| STRING_TOO_LARGE)
}

fn parse_bit_unit(raw: &[u8]) -> Result<BitUnit> {
  if raw.eq_ignore_ascii_case(b"BYTE") {
    Ok(BitUnit::Byte)
  } else if raw.eq_ignore_ascii_case(b"BIT") {
    Ok(BitUnit::Bit)
  } else {
    Err(SYNTAX)
  }
}

fn parse_bitop(raw: &[u8]) -> Result<BitOp> {
  if raw.eq_ignore_ascii_case(b"AND") {
    Ok(BitOp::And)
  } else if raw.eq_ignore_ascii_case(b"OR") {
    Ok(BitOp::Or)
  } else if raw.eq_ignore_ascii_case(b"XOR") {
    Ok(BitOp::Xor)
  } else if raw.eq_ignore_ascii_case(b"NOT") {
    Ok(BitOp::Not)
  } else {
    Err(SYNTAX)
  }
}

fn parse_bitfield_type(raw: &[u8]) -> Result<BitFieldType> {
  let (&prefix, rest) = raw.split_first().ok_or(BIT_TYPE)?;
  let signed = match prefix {
    b'i' => true,
    b'u' => false,
    _ => return Err(BIT_TYPE),
  };
  let bits = number::<i64>(rest).map_err(|_| BIT_TYPE)?;
  let max_bits = if signed { 64 } else { 63 };
  if bits < 1 || bits > max_bits {
    return Err(BIT_TYPE);
  }
  Ok(BitFieldType {
    signed,
    bits: bits as u8,
  })
}

fn parse_overflow(raw: &[u8]) -> Result<Overflow> {
  if raw.eq_ignore_ascii_case(b"WRAP") {
    Ok(Overflow::Wrap)
  } else if raw.eq_ignore_ascii_case(b"SAT") {
    Ok(Overflow::Sat)
  } else if raw.eq_ignore_ascii_case(b"FAIL") {
    Ok(Overflow::Fail)
  } else {
    Err(BIT_OVERFLOW)
  }
}

fn parse_bitfield_ops(args: &[CmdArg<'_>], read_only: bool) -> Result<Vec<BitFieldOp>> {
  let mut ops = Vec::new();
  let mut overflow = Overflow::Wrap;
  let mut idx = 1_usize;
  while idx < args.len() {
    let sub = args[idx].as_bytes();
    if sub.eq_ignore_ascii_case(b"GET") {
      if idx + 3 > args.len() {
        return Err(SYNTAX);
      }
      let ty = parse_bitfield_type(args[idx + 1].as_bytes())?;
      let offset = bit_offset(args[idx + 2].as_bytes(), true, ty.bits)?;
      ops.push(BitFieldOp::Get { ty, offset });
      idx += 3;
    } else if sub.eq_ignore_ascii_case(b"SET") {
      if read_only {
        return Err(BITFIELD_RO_ERR);
      }
      if idx + 4 > args.len() {
        return Err(SYNTAX);
      }
      let ty = parse_bitfield_type(args[idx + 1].as_bytes())?;
      let offset = bit_offset(args[idx + 2].as_bytes(), true, ty.bits)?;
      let val = number::<i64>(args[idx + 3].as_bytes())?;
      check_bitfield_len(offset, ty.bits)?;
      ops.push(BitFieldOp::Set {
        ty,
        offset,
        val,
        overflow,
      });
      idx += 4;
    } else if sub.eq_ignore_ascii_case(b"INCRBY") {
      if read_only {
        return Err(BITFIELD_RO_ERR);
      }
      if idx + 4 > args.len() {
        return Err(SYNTAX);
      }
      let ty = parse_bitfield_type(args[idx + 1].as_bytes())?;
      let offset = bit_offset(args[idx + 2].as_bytes(), true, ty.bits)?;
      let incr = number::<i64>(args[idx + 3].as_bytes())?;
      check_bitfield_len(offset, ty.bits)?;
      ops.push(BitFieldOp::IncrBy {
        ty,
        offset,
        incr,
        overflow,
      });
      idx += 4;
    } else if sub.eq_ignore_ascii_case(b"OVERFLOW") {
      if read_only {
        return Err(BITFIELD_RO_ERR);
      }
      if idx + 2 > args.len() {
        return Err(SYNTAX);
      }
      overflow = parse_overflow(args[idx + 1].as_bytes())?;
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(ops)
}

fn get_unsigned_bits(buf: &[u8], offset: u64, bits: u8) -> u64 {
  let mut val = 0_u64;
  for i in 0..u64::from(bits) {
    let pos = offset + i;
    let byte_idx = (pos / 8) as usize;
    let bit_in_byte = 7 - (pos % 8);
    let bit = buf.get(byte_idx).map_or(0, |&b| (b >> bit_in_byte) & 1);
    val = (val << 1) | u64::from(bit);
  }
  val
}

fn set_unsigned_bits(buf: &mut [u8], offset: u64, bits: u8, val: u64) {
  let total = u64::from(bits);
  for i in 0..total {
    let pos = offset + i;
    let byte_idx = (pos / 8) as usize;
    let bit_in_byte = 7 - (pos % 8);
    let bit = ((val >> (total - 1 - i)) & 1) as u8;
    if let Some(slot) = buf.get_mut(byte_idx) {
      let mask = !(1_u8 << bit_in_byte);
      *slot = (*slot & mask) | (bit << bit_in_byte);
    }
  }
}

fn sign_extend(raw: u64, bits: u8) -> i64 {
  if bits == 64 {
    raw as i64
  } else {
    let shift = 64 - u32::from(bits);
    ((raw << shift) as i64) >> shift
  }
}

fn read_bitfield(buf: &[u8], offset: u64, ty: BitFieldType) -> i64 {
  let raw = get_unsigned_bits(buf, offset, ty.bits);
  if ty.signed {
    sign_extend(raw, ty.bits)
  } else {
    raw as i64
  }
}

fn apply_overflow_unsigned(cur: u64, delta: i64, bits: u8, mode: Overflow) -> Option<(i64, u64)> {
  let max = (1_u64 << bits) - 1;
  let target = i128::from(cur) + i128::from(delta);
  let max_i128 = i128::from(max);
  let next = if target < 0 || target > max_i128 {
    match mode {
      Overflow::Fail => return None,
      Overflow::Sat => {
        if target < 0 {
          0
        } else {
          max
        }
      }
      Overflow::Wrap => cur.wrapping_add(delta as u64) & max,
    }
  } else {
    target as u64
  };
  Some((next as i64, next))
}

fn apply_overflow_signed(cur: i64, delta: i64, bits: u8, mode: Overflow) -> Option<(i64, u64)> {
  let min = -(1_i128 << (bits - 1));
  let max = (1_i128 << (bits - 1)) - 1;
  let mask = if bits == 64 {
    u64::MAX
  } else {
    (1_u64 << bits) - 1
  };
  let target = i128::from(cur) + i128::from(delta);
  let (next, raw) = if target < min || target > max {
    match mode {
      Overflow::Fail => return None,
      Overflow::Sat => {
        let clamped = if target < min { min as i64 } else { max as i64 };
        (clamped, (clamped as u64) & mask)
      }
      Overflow::Wrap => {
        let wrapped = (cur as u64).wrapping_add(delta as u64) & mask;
        (sign_extend(wrapped, bits), wrapped)
      }
    }
  } else {
    let exact = target as i64;
    (exact, (exact as u64) & mask)
  };
  Some((next, raw))
}

fn apply_bitfield_delta(
  cur: i64,
  delta: i64,
  ty: BitFieldType,
  mode: Overflow,
) -> Option<(i64, u64)> {
  if ty.signed {
    apply_overflow_signed(cur, delta, ty.bits, mode)
  } else {
    apply_overflow_unsigned(cur as u64, delta, ty.bits, mode)
  }
}

fn exec_bitfield_op(buf: &mut Vec<u8>, op: BitFieldOp, dirty: &mut bool) -> Result<Reply> {
  match op {
    BitFieldOp::Get { ty, offset } => Ok(Reply::Integer(read_bitfield(buf, offset, ty))),
    BitFieldOp::Set {
      ty,
      offset,
      val,
      overflow,
    } => {
      let old = read_bitfield(buf, offset, ty);
      let Some((_, raw)) = apply_bitfield_delta(0, val, ty, overflow) else {
        return Ok(Reply::Null);
      };
      let need = check_bitfield_len(offset, ty.bits)?;
      if need > buf.len() {
        buf.resize(need, 0);
      }
      set_unsigned_bits(buf, offset, ty.bits, raw);
      *dirty = true;
      Ok(Reply::Integer(old))
    }
    BitFieldOp::IncrBy {
      ty,
      offset,
      incr,
      overflow,
    } => {
      let cur = read_bitfield(buf, offset, ty);
      let Some((next, raw)) = apply_bitfield_delta(cur, incr, ty, overflow) else {
        return Ok(Reply::Null);
      };
      let need = check_bitfield_len(offset, ty.bits)?;
      if need > buf.len() {
        buf.resize(need, 0);
      }
      set_unsigned_bits(buf, offset, ty.bits, raw);
      *dirty = true;
      Ok(Reply::Integer(next))
    }
  }
}

fn normalize_bitcount_range(len: u64, start: i64, end: i64) -> Option<(u64, u64)> {
  if len == 0 {
    return None;
  }
  let start = i128::from(start);
  let end = i128::from(end);
  // Match Valkey's pre-clamp check so reversed negative ranges return 0.
  if start < 0 && end < 0 && start > end {
    return None;
  }
  let len = i128::from(len);
  let s = if start < 0 { start + len } else { start }.max(0);
  let e = if end < 0 { end + len } else { end }.clamp(0, len - 1);
  if s > e {
    return None;
  }
  Some((s as u64, e as u64))
}

fn normalize_bitpos_range(len: u64, start: i64, end: Option<i64>) -> Option<(u64, u64)> {
  if len == 0 {
    return None;
  }
  // Match normalize_bitcount_range so reversed negative ranges return -1.
  if let Some(end_raw) = end
    && start < 0
    && end_raw < 0
    && start > end_raw
  {
    return None;
  }
  let len = i128::from(len);
  let s = i128::from(start);
  let s = if s < 0 { s + len } else { s }.max(0);
  let e = end.map_or(len - 1, i128::from);
  let e = if e < 0 { e + len } else { e }.clamp(0, len - 1);
  if s > e {
    return None;
  }
  Some((s as u64, e as u64))
}

fn popcount_bytes(buf: &[u8], start: u64, end: u64) -> i64 {
  let Some(slice) = buf.get(start as usize..=end as usize) else {
    return 0;
  };
  let mut total = 0_i64;
  for &byte in slice {
    total += i64::from(byte.count_ones());
  }
  total
}

fn popcount_bits(buf: &[u8], start_bit: u64, end_bit: u64) -> i64 {
  let first_byte = (start_bit / 8) as usize;
  let last_byte = (end_bit / 8) as usize;
  let Some(slice) = buf.get(first_byte..=last_byte) else {
    return 0;
  };
  let first_mask = 0xff_u8 >> (start_bit % 8);
  let last_mask = 0xff_u8 << (7 - (end_bit % 8));
  match slice {
    [] => 0,
    [single] => i64::from((single & first_mask & last_mask).count_ones()),
    [first, mid @ .., last] => {
      let mut total =
        i64::from((first & first_mask).count_ones()) + i64::from((last & last_mask).count_ones());
      for &byte in mid {
        total += i64::from(byte.count_ones());
      }
      total
    }
  }
}

fn find_bit(buf: &[u8], bit: u8, start_bit: u64, end_bit: u64) -> Option<u64> {
  let first_byte = (start_bit / 8) as usize;
  let last_byte = (end_bit / 8) as usize;
  let slice = buf.get(first_byte..=last_byte)?;
  let first_mask = 0xff_u8 >> (start_bit % 8);
  let last_mask = 0xff_u8 << (7 - (end_bit % 8));
  let match_byte = |raw: u8, mask: u8| {
    let target = if bit == 1 { raw } else { !raw } & mask;
    (target != 0).then(|| u64::from(target.leading_zeros()))
  };
  match slice {
    [] => None,
    [single] => match_byte(*single, first_mask & last_mask).map(|b| first_byte as u64 * 8 + b),
    [first, mid @ .., last] => {
      if let Some(b) = match_byte(*first, first_mask) {
        return Some(first_byte as u64 * 8 + b);
      }
      for (offset, &raw) in mid.iter().enumerate() {
        if let Some(b) = match_byte(raw, 0xff) {
          return Some((first_byte + 1 + offset) as u64 * 8 + b);
        }
      }
      match_byte(*last, last_mask).map(|b| last_byte as u64 * 8 + b)
    }
  }
}

fn combine_bitop(op: BitOp, srcs: &[&[u8]], max_len: usize) -> Vec<u8> {
  let mut out = vec![0_u8; max_len];
  match op {
    BitOp::Not => {
      if let Some(&src) = srcs.first() {
        for (dst, &byte) in out.iter_mut().zip(src) {
          *dst = !byte;
        }
      }
    }
    BitOp::And => {
      let common = srcs.iter().map(|s| s.len()).min().unwrap_or(0);
      if common > 0
        && let Some((&first, rest)) = srcs.split_first()
      {
        out[..common].copy_from_slice(&first[..common]);
        for &src in rest {
          for (dst, &byte) in out[..common].iter_mut().zip(src) {
            *dst &= byte;
          }
        }
      }
    }
    BitOp::Or => {
      for &src in srcs {
        for (dst, &byte) in out.iter_mut().zip(src) {
          *dst |= byte;
        }
      }
    }
    BitOp::Xor => {
      for &src in srcs {
        for (dst, &byte) in out.iter_mut().zip(src) {
          *dst ^= byte;
        }
      }
    }
  }
  out
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn bit_cmd(
    &mut self,
    cmd: BitCmd,
    access: &Access,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if matches!(cmd, BitCmd::BitOp) {
      return self.bitop(access, args).await;
    }
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      BitCmd::GetBit => self.getbit(&k, args).await,
      BitCmd::SetBit => self.setbit(k, args).await,
      BitCmd::BitCount => self.bitcount(&k, args).await,
      BitCmd::BitPos => self.bitpos(&k, args).await,
      BitCmd::BitField => self.bitfield(k, args, false).await,
      BitCmd::BitFieldRo => self.bitfield_ro(&k, args).await,
      BitCmd::BitOp => Err(SYNTAX),
    }
  }

  async fn getbit(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 2 {
      return Err(SYNTAX);
    }
    let offset = bit_offset(args[1].as_bytes(), false, 1)?;
    let raw = self.txn.get(k, None).await?;
    let body = live_string(raw.as_deref(), self.now)?;
    let byte_idx = (offset / 8) as usize;
    let bit_in_byte = 7 - (offset % 8);
    let bit = body
      .and_then(|b| b.get(byte_idx))
      .map_or(0, |&byte| (byte >> bit_in_byte) & 1);
    Ok(Reply::Integer(i64::from(bit)))
  }

  async fn setbit(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let offset = bit_offset(args[1].as_bytes(), false, 1)?;
    let value = number::<i64>(args[2].as_bytes()).map_err(|_| BIT_VALUE)?;
    if value != 0 && value != 1 {
      return Err(BIT_VALUE);
    }
    let (expiry, mut buf) = self
      .load_key(&k, TAG_STRING)
      .await?
      .unwrap_or((0, Vec::new()));
    let byte_idx = (offset / 8) as usize;
    let bit_in_byte = 7 - (offset % 8);
    if byte_idx >= buf.len() {
      buf.resize(byte_idx + 1, 0);
    }
    let slot = buf.get_mut(byte_idx).ok_or(Failure::Storage)?;
    let old_bit = (*slot >> bit_in_byte) & 1;
    let mask = !(1_u8 << bit_in_byte);
    *slot = (*slot & mask) | ((value as u8) << bit_in_byte);
    self.put(k, pack(&buf, expiry))?;
    Ok(Reply::Integer(i64::from(old_bit)))
  }

  async fn bitcount(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let range = match args.len() {
      1 => None,
      3 => Some((
        number::<i64>(args[1].as_bytes())?,
        number::<i64>(args[2].as_bytes())?,
        BitUnit::Byte,
      )),
      4 => Some((
        number::<i64>(args[1].as_bytes())?,
        number::<i64>(args[2].as_bytes())?,
        parse_bit_unit(args[3].as_bytes())?,
      )),
      _ => return Err(SYNTAX),
    };
    let raw = self.txn.get(k, None).await?;
    let Some(body) = live_string(raw.as_deref(), self.now)? else {
      return Ok(Reply::Integer(0));
    };
    if body.is_empty() {
      return Ok(Reply::Integer(0));
    }
    let count = match range {
      None => popcount_bytes(body, 0, (body.len() - 1) as u64),
      Some((start, end, BitUnit::Byte)) => {
        match normalize_bitcount_range(body.len() as u64, start, end) {
          Some((s, e)) => popcount_bytes(body, s, e),
          None => 0,
        }
      }
      Some((start, end, BitUnit::Bit)) => {
        let bit_len = (body.len() as u64).checked_mul(8).ok_or(INTEGER)?;
        match normalize_bitcount_range(bit_len, start, end) {
          Some((s, e)) => popcount_bits(body, s, e),
          None => 0,
        }
      }
    };
    Ok(Reply::Integer(count))
  }

  async fn bitpos(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 || args.len() > 5 {
      return Err(SYNTAX);
    }
    let bit = number::<i64>(args[1].as_bytes()).map_err(|_| BITPOS_BIT)?;
    if bit != 0 && bit != 1 {
      return Err(BITPOS_BIT);
    }
    let start = match args.get(2) {
      Some(arg) => number::<i64>(arg.as_bytes())?,
      None => 0,
    };
    let end = match args.get(3) {
      Some(arg) => Some(number::<i64>(arg.as_bytes())?),
      None => None,
    };
    let unit = match args.get(4) {
      Some(arg) => parse_bit_unit(arg.as_bytes())?,
      None => BitUnit::Byte,
    };
    let raw = self.txn.get(k, None).await?;
    let Some(body) = live_string(raw.as_deref(), self.now)? else {
      return Ok(Reply::Integer(if bit == 0 { 0 } else { -1 }));
    };
    if body.is_empty() {
      return Ok(Reply::Integer(if bit == 0 { 0 } else { -1 }));
    }
    let byte_len = body.len() as u64;
    let total = match unit {
      BitUnit::Byte => byte_len,
      BitUnit::Bit => byte_len.checked_mul(8).ok_or(INTEGER)?,
    };
    let Some((s, e)) = normalize_bitpos_range(total, start, end) else {
      return Ok(Reply::Integer(-1));
    };
    let (start_bit, end_bit) = match unit {
      BitUnit::Byte => (s * 8, e * 8 + 7),
      BitUnit::Bit => (s, e),
    };
    if let Some(pos) = find_bit(body, bit as u8, start_bit, end_bit) {
      return Ok(Reply::Integer(i64::try_from(pos).map_err(|_| INTEGER)?));
    }
    if bit == 0 && end.is_none() {
      let full_bits = byte_len.checked_mul(8).ok_or(INTEGER)?;
      return Ok(Reply::Integer(
        i64::try_from(full_bits).map_err(|_| INTEGER)?,
      ));
    }
    Ok(Reply::Integer(-1))
  }

  async fn bitop(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 3 {
      return Err(SYNTAX);
    }
    let op = parse_bitop(args[0].as_bytes())?;
    if op == BitOp::Not && args.len() != 3 {
      return Err(BITOP_NOT);
    }
    let dest_raw = args[1].as_bytes();
    access.check(dest_raw, true)?;
    let mut owned_keys = Vec::with_capacity(args.len() - 2);
    for arg in &args[2..] {
      let raw = arg.as_bytes();
      access.check(raw, false)?;
      owned_keys.push(key(self.head, raw));
    }
    let refs: Vec<&[u8]> = owned_keys.iter().map(Vec::as_slice).collect();
    let values = self.txn.batch_get(&refs, None).await?;
    let mut srcs = Vec::with_capacity(values.len());
    let mut max_len = 0_usize;
    for value in &values {
      let body = live_string(value.as_deref(), self.now)?.unwrap_or(&[]);
      max_len = max_len.max(body.len());
      srcs.push(body);
    }
    let dest_key = key(self.head, dest_raw);
    if max_len == 0 {
      self.delete_existing_main_key(dest_key).await?;
      return Ok(Reply::Integer(0));
    }
    self.clear_existing_expire_index(&dest_key).await?;
    let out = combine_bitop(op, &srcs, max_len);
    self.put(dest_key, pack(&out, 0))?;
    count_reply(max_len)
  }

  async fn bitfield(&mut self, k: Vec<u8>, args: &[CmdArg<'_>], read_only: bool) -> Result<Reply> {
    let ops = parse_bitfield_ops(args, read_only)?;
    let (expiry, mut buf) = self
      .load_key(&k, TAG_STRING)
      .await?
      .unwrap_or((0, Vec::new()));
    let mut dirty = false;
    let mut replies = Vec::with_capacity(ops.len());
    for op in ops {
      replies.push(exec_bitfield_op(&mut buf, op, &mut dirty)?);
    }
    if dirty {
      self.put(k, pack(&buf, expiry))?;
    }
    Ok(Reply::Array(replies))
  }

  async fn bitfield_ro(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let ops = parse_bitfield_ops(args, true)?;
    let raw = self.txn.get(k, None).await?;
    let body = live_string(raw.as_deref(), self.now)?.unwrap_or(&[]);
    let mut replies = Vec::with_capacity(ops.len());
    for op in ops {
      if let BitFieldOp::Get { ty, offset } = op {
        replies.push(Reply::Integer(read_bitfield(body, offset, ty)));
      }
    }
    Ok(Reply::Array(replies))
  }
}
