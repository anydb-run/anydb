//! Versioned slot metadata, tombstones, and disjoint replica key namespaces.

use core::{
  mem::{size_of, take},
  str::from_utf8,
};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, StreamClass,
};
use anydb_spi_type::Epoch;
use byte_b64::B64_ORD;

/// Compact 1-byte header: bit flags for present slots (no redundant WREP shell or outer CRC).
const SLOT_HEADER_LEN: usize = 1;
/// Fixed encoded byte length of one [`StateEntry`].
const ENTRY_LEN: usize = 53;
/// Maximum stack buffer size needed to encode any [`SlotState`].
pub(crate) const MAX_SLOT_BYTES: usize = SLOT_HEADER_LEN + ENTRY_LEN * 2;

const FLAG_COMMITTED: u8 = 1 << 0;
const FLAG_PREPARED: u8 = 1 << 1;
const FLAG_KIND_TOMBSTONE: u8 = 1 << 5;

const META_PREFIX: &str = "m/";
const BLOB_PREFIX: &str = "d/";
const B64_INVALID: u8 = 0xFF;

const B64_ORD_DEC: [u8; 256] = {
  let mut table = [B64_INVALID; 256];
  let mut idx = 0_usize;
  while idx < B64_ORD.len() {
    table[B64_ORD[idx] as usize] = idx as u8;
    idx += 1;
  }
  table
};

/// Totally ordered unique version stamp assigned to each logical write or delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct WriteVer {
  /// Fencing epoch bound to this write.
  pub epoch: Epoch,
  /// Monotonic sequence number derived from a quorum read.
  pub seq: u64,
  /// Unique writer identifier breaking ties between concurrent writers.
  pub writer_id: u64,
  /// Monotonic per-writer operation sequence eliminating retry key collisions without hashing.
  pub attempt_seq: u64,
}

/// Entry state stored inside a quorum slot record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordKind {
  Live,
  Tombstone,
}

#[repr(C, packed)]
struct StateEntryWire {
  epoch: [u8; 8],
  seq: [u8; 8],
  writer_id: [u8; 8],
  attempt_seq: [u8; 8],
  size_byte: [u8; 8],
  etag: [u8; 8],
  checksum_val: [u8; 4],
  packed_flags: u8,
}

const _: () = assert!(size_of::<StateEntryWire>() == ENTRY_LEN && ENTRY_LEN <= 53);

impl StateEntryWire {
  fn from_entry(entry: StateEntry) -> Self {
    Self {
      epoch: entry.ver.epoch.0.to_le_bytes(),
      seq: entry.ver.seq.to_le_bytes(),
      writer_id: entry.ver.writer_id.to_le_bytes(),
      attempt_seq: entry.ver.attempt_seq.to_le_bytes(),
      size_byte: entry.size_byte.to_le_bytes(),
      etag: entry.etag.to_le_bytes(),
      checksum_val: entry.checksum.value.to_le_bytes(),
      packed_flags: entry.pack_flags(),
    }
  }

  fn write_to(&self, mut dst: &mut [u8]) {
    put_chunk(&mut dst, self.epoch);
    put_chunk(&mut dst, self.seq);
    put_chunk(&mut dst, self.writer_id);
    put_chunk(&mut dst, self.attempt_seq);
    put_chunk(&mut dst, self.size_byte);
    put_chunk(&mut dst, self.etag);
    put_chunk(&mut dst, self.checksum_val);
    put_chunk(&mut dst, [self.packed_flags]);
  }
}

#[inline]
fn put_chunk<const N: usize>(dst: &mut &mut [u8], val: [u8; N]) {
  if let Some((head, tail)) = take(dst).split_first_chunk_mut::<N>() {
    *head = val;
    *dst = tail;
  }
}

#[inline]
fn len_u32(len: usize) -> u32 {
  u32::try_from(len).unwrap_or(u32::MAX)
}

#[inline]
fn take_u64_le(src: &mut &[u8]) -> ObjResult<u64> {
  let (head, tail) = src.split_first_chunk::<8>().ok_or(ObjErr::Corrupt {
    expected: 8,
    actual: len_u32(src.len()),
  })?;
  *src = tail;
  Ok(u64::from_le_bytes(*head))
}

#[inline]
fn take_u32_le(src: &mut &[u8]) -> ObjResult<u32> {
  let (head, tail) = src.split_first_chunk::<4>().ok_or(ObjErr::Corrupt {
    expected: 4,
    actual: len_u32(src.len()),
  })?;
  *src = tail;
  Ok(u32::from_le_bytes(*head))
}

#[inline]
fn take_u8(src: &mut &[u8]) -> ObjResult<u8> {
  let (head, tail) = src.split_first().ok_or(ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;
  *src = tail;
  Ok(*head)
}

/// Committed or prepared version descriptor persisted in `m/{key}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StateEntry {
  pub(crate) ver: WriteVer,
  pub(crate) kind: RecordKind,
  pub(crate) size_byte: u64,
  pub(crate) etag: u64,
  pub(crate) checksum: Checksum,
  pub(crate) codec: CodecKind,
  pub(crate) high_entropy_hint: bool,
  pub(crate) stream_class: StreamClass,
}

impl StateEntry {
  pub(crate) fn into_meta(self, key: ObjKey) -> ObjMeta {
    ObjMeta {
      key,
      size_byte: self.size_byte,
      etag: self.etag,
      checksum: self.checksum,
      epoch: self.ver.epoch,
      version: self.ver.seq,
      codec: self.codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class: self.stream_class,
    }
  }

  #[inline]
  fn pack_flags(self) -> u8 {
    (self.codec.tag() & 0x03)
      | ((self.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.high_entropy_hint) << 4)
      | (u8::from(self.kind == RecordKind::Tombstone) << 5)
      | ((self.checksum.alg.tag() & 0x03) << 6)
  }

  fn encode_into(self, dst: &mut [u8]) {
    StateEntryWire::from_entry(self).write_to(dst);
  }

  fn decode(bytes: &[u8]) -> ObjResult<Self> {
    if bytes.len() != ENTRY_LEN {
      return Err(ObjErr::Corrupt {
        expected: ENTRY_LEN as u32,
        actual: len_u32(bytes.len()),
      });
    }
    let mut cur = bytes;
    let epoch = Epoch(take_u64_le(&mut cur)?);
    let seq = take_u64_le(&mut cur)?;
    let writer_id = take_u64_le(&mut cur)?;
    let attempt_seq = take_u64_le(&mut cur)?;
    let size_byte = take_u64_le(&mut cur)?;
    let etag = take_u64_le(&mut cur)?;
    let checksum_val = take_u32_le(&mut cur)?;
    let flags = take_u8(&mut cur)?;
    let codec = CodecKind::from_tag(flags & 0x03).ok_or(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(flags),
    })?;
    let stream_class = StreamClass::from_tag((flags >> 2) & 0x03).ok_or(ObjErr::Corrupt {
      expected: 1,
      actual: u32::from(flags),
    })?;
    let high_entropy_hint = (flags & 0x10) != 0;
    let kind = if (flags & FLAG_KIND_TOMBSTONE) != 0 {
      RecordKind::Tombstone
    } else {
      RecordKind::Live
    };
    let alg = ChecksumAlg::from_tag((flags >> 6) & 0x03)?;
    Ok(Self {
      ver: WriteVer {
        epoch,
        seq,
        writer_id,
        attempt_seq,
      },
      kind,
      size_byte,
      etag,
      checksum: Checksum::new(alg, checksum_val),
      codec,
      high_entropy_hint,
      stream_class,
    })
  }
}

/// Monotonic two-slot state persisted for each logical key under `m/{key}`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SlotState {
  /// Highest quorum-committed entry (live or tombstone). Never overwritten by a prepare.
  pub(crate) committed: Option<StateEntry>,
  /// Optional higher prepared entry awaiting commit proof.
  pub(crate) prepared: Option<StateEntry>,
}

impl SlotState {
  pub(crate) fn max_seq(&self) -> u64 {
    let c = self.committed.map_or(0, |e| e.ver.seq);
    let p = self.prepared.map_or(0, |e| e.ver.seq);
    c.max(p)
  }

  pub(crate) fn max_epoch(&self) -> Epoch {
    let c = self.committed.map_or(Epoch(0), |e| e.ver.epoch);
    let p = self.prepared.map_or(Epoch(0), |e| e.ver.epoch);
    c.max(p)
  }

  /// Records a verified prepared entry without ever altering `committed`.
  pub(crate) fn with_prepare_exact(mut self, entry: StateEntry) -> Self {
    self.prepared = Some(entry);
    self
  }

  /// Advances `committed` monotonically and drops any superseded `prepared` entry.
  pub(crate) fn with_commit(mut self, entry: StateEntry) -> Self {
    if self.committed.is_none_or(|cur| entry.ver > cur.ver) {
      self.committed = Some(entry);
    }
    if let (Some(c), Some(p)) = (self.committed, self.prepared)
      && (p.ver <= c.ver || p.ver.seq <= c.ver.seq)
    {
      self.prepared = None;
    }
    self
  }

  /// Removes a prepared entry only when it matches `ver`.
  pub(crate) fn clear_prepared_if(mut self, ver: WriteVer) -> Self {
    if self.prepared.is_some_and(|p| p.ver == ver) {
      self.prepared = None;
    }
    self
  }

  pub(crate) fn encode_into(&self, out: &mut [u8; MAX_SLOT_BYTES]) -> usize {
    let mut flags = 0_u8;
    let mut off = SLOT_HEADER_LEN;
    if let Some(c) = self.committed {
      flags |= FLAG_COMMITTED;
      c.encode_into(&mut out[off..off + ENTRY_LEN]);
      off += ENTRY_LEN;
    }
    if let Some(p) = self.prepared {
      flags |= FLAG_PREPARED;
      p.encode_into(&mut out[off..off + ENTRY_LEN]);
      off += ENTRY_LEN;
    }
    out[0] = flags;
    off
  }

  pub(crate) fn decode(raw: &[u8]) -> ObjResult<Self> {
    if raw.is_empty() {
      return Err(ObjErr::Corrupt {
        expected: SLOT_HEADER_LEN as u32,
        actual: 0,
      });
    }
    let flags = raw[0];
    if (flags & !(FLAG_COMMITTED | FLAG_PREPARED)) != 0 {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(flags),
      });
    }
    let has_c = (flags & FLAG_COMMITTED) != 0;
    let has_p = (flags & FLAG_PREPARED) != 0;
    let expected_len =
      SLOT_HEADER_LEN + usize::from(has_c) * ENTRY_LEN + usize::from(has_p) * ENTRY_LEN;
    if raw.len() != expected_len {
      return Err(ObjErr::Corrupt {
        expected: expected_len as u32,
        actual: raw.len() as u32,
      });
    }
    let mut off = SLOT_HEADER_LEN;
    let committed = if has_c {
      let entry = StateEntry::decode(&raw[off..off + ENTRY_LEN])?;
      off += ENTRY_LEN;
      Some(entry)
    } else {
      None
    };
    let prepared = if has_p {
      Some(StateEntry::decode(&raw[off..off + ENTRY_LEN])?)
    } else {
      None
    };
    Ok(Self {
      committed,
      prepared,
    })
  }
}

/// Builds the replica metadata key `m/{key}`.
pub(crate) fn meta_key(key: &ObjKey) -> ObjResult<ObjKey> {
  let raw = format!("{META_PREFIX}{}", key.as_str());
  ObjKey::parse(&raw)
}

/// Builds the replica metadata prefix `m/{prefix}`.
pub(crate) fn meta_prefix(prefix: &str) -> String {
  format!("{META_PREFIX}{prefix}")
}

/// Strips the `m/` namespace prefix from a replica metadata key.
pub(crate) fn strip_meta_key(raw: &str) -> Option<&str> {
  raw.strip_prefix(META_PREFIX)
}

// Prefix-free order-preserving big-endian varint encoding (`0..=u64::MAX` -> 1..=9 bytes).
#[inline]
fn push_ord_u64(v: u64, dst: &mut [u8; 36], pos: &mut usize) {
  if v <= 240 {
    dst[*pos] = v as u8;
    *pos += 1;
  } else if v <= 2288 {
    let d = v - 241;
    dst[*pos] = 241 + (d >> 8) as u8;
    dst[*pos + 1] = (d & 0xFF) as u8;
    *pos += 2;
  } else if v <= 67_824 {
    let d = v - 2289;
    dst[*pos] = 249;
    dst[*pos + 1] = (d >> 8) as u8;
    dst[*pos + 2] = (d & 0xFF) as u8;
    *pos += 3;
  } else {
    let len = (64_usize.saturating_sub(v.leading_zeros() as usize)).div_ceil(8);
    dst[*pos] = 247 + len as u8;
    let be = v.to_be_bytes();
    dst[*pos + 1..*pos + 1 + len].copy_from_slice(&be[8 - len..]);
    *pos += 1 + len;
  }
}

fn encode_compact_ver(ver: WriteVer) -> ([u8; 48], usize) {
  let mut raw = [0_u8; 36];
  let mut pos = 0_usize;
  push_ord_u64(ver.epoch.0, &mut raw, &mut pos);
  push_ord_u64(ver.seq, &mut raw, &mut pos);
  push_ord_u64(ver.writer_id, &mut raw, &mut pos);
  push_ord_u64(ver.attempt_seq, &mut raw, &mut pos);

  let mut out = [0_u8; 48];
  let mut oi = 0_usize;
  let mut ri = 0_usize;
  while ri + 3 <= pos {
    let b0 = raw[ri];
    let b1 = raw[ri + 1];
    let b2 = raw[ri + 2];
    out[oi] = B64_ORD[usize::from(b0 >> 2)];
    out[oi + 1] = B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    out[oi + 2] = B64_ORD[usize::from(((b1 & 0x0F) << 2) | (b2 >> 6))];
    out[oi + 3] = B64_ORD[usize::from(b2 & 0x3F)];
    ri += 3;
    oi += 4;
  }
  let rem = pos - ri;
  if rem == 1 {
    let b0 = raw[ri];
    out[oi] = B64_ORD[usize::from(b0 >> 2)];
    out[oi + 1] = B64_ORD[usize::from((b0 & 0x03) << 4)];
    oi += 2;
  } else if rem == 2 {
    let b0 = raw[ri];
    let b1 = raw[ri + 1];
    out[oi] = B64_ORD[usize::from(b0 >> 2)];
    out[oi + 1] = B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    out[oi + 2] = B64_ORD[usize::from((b1 & 0x0F) << 2)];
    oi += 3;
  }
  (out, oi)
}

#[inline]
fn pull_ord_u64(src: &mut &[u8]) -> Option<u64> {
  let (&tag, rest) = src.split_first()?;
  if tag <= 240 {
    *src = rest;
    return Some(u64::from(tag));
  }
  if tag <= 248 {
    let (&b1, tail) = rest.split_first()?;
    *src = tail;
    return Some((((u64::from(tag - 241)) << 8) | u64::from(b1)) + 241);
  }
  if tag == 249 {
    let (&[b1, b2], tail) = rest.split_first_chunk::<2>()?;
    *src = tail;
    return Some(((u64::from(b1) << 8) | u64::from(b2)) + 2289);
  }
  let len = usize::from(tag - 247);
  if !(3..=8).contains(&len) {
    return None;
  }
  let (payload, tail) = rest.split_at_checked(len)?;
  if len > 3 && payload.first() == Some(&0) {
    return None;
  }
  let mut v = 0_u64;
  for &b in payload {
    v = (v << 8) | u64::from(b);
  }
  if v <= 67_824 {
    return None;
  }
  *src = tail;
  Some(v)
}

fn decode_compact_ver(tok: &[u8]) -> Option<WriteVer> {
  if tok.is_empty() || tok.len() > 48 {
    return None;
  }
  let rem = tok.len() % 4;
  if rem == 1 {
    return None;
  }
  let mut raw = [0_u8; 36];
  let mut out_pos = 0_usize;
  let (chunks, tail) = tok.as_chunks::<4>();
  for &[a, b, c, d] in chunks {
    let v0 = B64_ORD_DEC[usize::from(a)];
    let v1 = B64_ORD_DEC[usize::from(b)];
    let v2 = B64_ORD_DEC[usize::from(c)];
    let v3 = B64_ORD_DEC[usize::from(d)];
    if (v0 | v1 | v2 | v3) == B64_INVALID {
      return None;
    }
    raw[out_pos] = (v0 << 2) | (v1 >> 4);
    raw[out_pos + 1] = (v1 << 4) | (v2 >> 2);
    raw[out_pos + 2] = (v2 << 6) | v3;
    out_pos += 3;
  }
  match *tail {
    [] => {}
    [a, b] => {
      let v0 = B64_ORD_DEC[usize::from(a)];
      let v1 = B64_ORD_DEC[usize::from(b)];
      if (v0 | v1) == B64_INVALID || (v1 & 0x0F) != 0 {
        return None;
      }
      raw[out_pos] = (v0 << 2) | (v1 >> 4);
      out_pos += 1;
    }
    [a, b, c] => {
      let v0 = B64_ORD_DEC[usize::from(a)];
      let v1 = B64_ORD_DEC[usize::from(b)];
      let v2 = B64_ORD_DEC[usize::from(c)];
      if (v0 | v1 | v2) == B64_INVALID || (v2 & 0x03) != 0 {
        return None;
      }
      raw[out_pos] = (v0 << 2) | (v1 >> 4);
      raw[out_pos + 1] = (v1 << 4) | (v2 >> 2);
      out_pos += 2;
    }
    _ => return None,
  }
  let mut cur = &raw[..out_pos];
  let epoch = Epoch(pull_ord_u64(&mut cur)?);
  let seq = pull_ord_u64(&mut cur)?;
  let writer_id = pull_ord_u64(&mut cur)?;
  let attempt_seq = pull_ord_u64(&mut cur)?;
  if !cur.is_empty() {
    return None;
  }
  Some(WriteVer {
    epoch,
    seq,
    writer_id,
    attempt_seq,
  })
}

/// Parses a version-bound payload blob key `d/{packed_ver}/{key}` into `(ver, logical_key)`.
///
/// Rejects malformed or non-canonical tokens, non-zero base64 trailing bits,
/// trailing bytes after the four version varints, and empty logical keys.
pub(crate) fn parse_blob_key(raw: &str) -> Option<(WriteVer, &str)> {
  let rest = raw.strip_prefix(BLOB_PREFIX)?;
  let (tok, key) = rest.split_once('/')?;
  if key.is_empty() {
    return None;
  }
  let ver = decode_compact_ver(tok.as_bytes())?;
  Some((ver, key))
}

/// Builds the immutable compact version-bound payload blob key `d/{packed_ver}/{key}`.
pub(crate) fn blob_key(key: &ObjKey, ver: WriteVer) -> ObjResult<ObjKey> {
  let (tok, tok_len) = encode_compact_ver(ver);
  let tok_str = from_utf8(&tok[..tok_len])
    .map_err(|_| ObjErr::Protocol("wal version token is not valid utf-8".into()))?;
  if tok_str.is_empty() {
    return Err(ObjErr::Protocol("wal version token is empty".into()));
  }
  let mut raw = String::with_capacity(3 + tok_len + key.as_str().len());
  raw.push_str(BLOB_PREFIX);
  raw.push_str(tok_str);
  raw.push('/');
  raw.push_str(key.as_str());
  ObjKey::parse(&raw)
}
