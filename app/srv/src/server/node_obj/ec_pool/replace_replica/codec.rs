//! `PEVO` v1 ownership stamp and `wal_rep` `m/*` + `d/*` binary codecs for offline replica replacement.

use core::{mem::take, str::from_utf8};

use anydb_obj_wal_rep::{INLINE_META_MAX, WriteVer};
use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjResult, StreamClass};
use anydb_spi_type::Epoch;
use byte_b64::B64_ORD;
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use ihash::{hash64, hash128};

use super::super::EcPoolLayout;
use crate::error::{Error, Result};

pub(super) const VOL_OWNER_KEY: &str = "sys/node/vol_owner";
pub(super) const BLOB_PREFIX: &str = "d/";
const VOL_OWNER_MAGIC: [u8; 4] = *b"PEVO";
const VOL_OWNER_VERSION: u8 = 1;
const VOL_OWNER_LEN: usize = 56;

const SLOT_HEADER_LEN: usize = 1;
const ENTRY_LEN: usize = 53;
pub(super) const MAX_SLOT_BYTES: usize = SLOT_HEADER_LEN + ENTRY_LEN * 2;
const FLAG_COMMITTED: u8 = 1 << 0;
const FLAG_PREPARED: u8 = 1 << 1;
const FLAG_COMMITTED_INLINE: u8 = 1 << 2;
const FLAG_PREPARED_INLINE: u8 = 1 << 3;
const VALID_SLOT_FLAGS: u8 =
  FLAG_COMMITTED | FLAG_PREPARED | FLAG_COMMITTED_INLINE | FLAG_PREPARED_INLINE;
const FLAG_KIND_TOMBSTONE: u8 = 1 << 5;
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

/// Decoded `sys/node/vol_owner` (`PEVO` v1) volume ownership stamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct VolOwnerStamp {
  pub(super) ec_k: u8,
  pub(super) ec_m: u8,
  pub(super) pool_id: u32,
  pub(super) layout_gen: u64,
  pub(super) cluster_id: [u8; 16],
  pub(super) vol_uuid: [u8; 16],
}

pub(super) fn layout_cluster_id(layout: &EcPoolLayout) -> [u8; 16] {
  hash128(&icode::encode(layout)).to_le_bytes()
}

pub(super) fn encode_pevo(stamp: &VolOwnerStamp) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(VOL_OWNER_LEN);
  out.extend_from_slice(&VOL_OWNER_MAGIC);
  out.extend_from_slice(&[VOL_OWNER_VERSION, stamp.ec_k, stamp.ec_m, 0]);
  out.extend_from_slice(&stamp.pool_id.to_le_bytes());
  out.extend_from_slice(&stamp.layout_gen.to_le_bytes());
  out.extend_from_slice(&stamp.cluster_id);
  out.extend_from_slice(&stamp.vol_uuid);
  out.resize(VOL_OWNER_LEN, 0);
  if !seal_tagged_frame(&mut out) {
    return Err(Error::Server(String::from("seal PEVO frame failed")));
  }
  Ok(out)
}

pub(super) fn decode_pevo(raw: &[u8]) -> Result<VolOwnerStamp> {
  let bad = |why: &str| Error::Server(format!("corrupt {VOL_OWNER_KEY}: {why}"));
  if raw.len() != VOL_OWNER_LEN
    || raw[..4] != VOL_OWNER_MAGIC
    || raw[4] != VOL_OWNER_VERSION
    || raw[7] != 0
  {
    return Err(bad("invalid header"));
  }
  let Some(body) = verify_tagged_frame(raw) else {
    return Err(bad("crc32c mismatch"));
  };
  let pool_id = u32::from_le_bytes(body[8..12].try_into().map_err(|_| bad("pool_id"))?);
  let layout_gen = u64::from_le_bytes(body[12..20].try_into().map_err(|_| bad("layout_gen"))?);
  let cluster_id: [u8; 16] = body[20..36].try_into().map_err(|_| bad("cluster_id"))?;
  let vol_uuid: [u8; 16] = body[36..52].try_into().map_err(|_| bad("vol_uuid"))?;
  Ok(VolOwnerStamp {
    ec_k: body[5],
    ec_m: body[6],
    pool_id,
    layout_gen,
    cluster_id,
    vol_uuid,
  })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordKind {
  Live,
  Tombstone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StateEntry {
  pub(super) ver: WriteVer,
  pub(super) kind: RecordKind,
  pub(super) size_byte: u64,
  pub(super) etag: u64,
  pub(super) checksum: Checksum,
  pub(super) codec: CodecKind,
  pub(super) high_entropy_hint: bool,
  pub(super) stream_class: StreamClass,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct SlotState {
  pub(super) committed: Option<StateEntry>,
  pub(super) prepared: Option<StateEntry>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct SlotRecord {
  pub(super) committed: Option<StateEntry>,
  pub(super) committed_data: Option<Vec<u8>>,
  pub(super) prepared: Option<StateEntry>,
  pub(super) prepared_data: Option<Vec<u8>>,
}

#[inline]
fn put_chunk<const N: usize>(dst: &mut &mut [u8], val: [u8; N]) {
  if let Some((head, tail)) = take(dst).split_first_chunk_mut::<N>() {
    *head = val;
    *dst = tail;
  }
}

#[inline]
fn take_u64_le(src: &mut &[u8]) -> ObjResult<u64> {
  let (head, tail) = src.split_first_chunk::<8>().ok_or(ObjErr::Corrupt {
    expected: 8,
    actual: u32::try_from(src.len()).unwrap_or(u32::MAX),
  })?;
  *src = tail;
  Ok(u64::from_le_bytes(*head))
}

#[inline]
fn take_u32_le(src: &mut &[u8]) -> ObjResult<u32> {
  let (head, tail) = src.split_first_chunk::<4>().ok_or(ObjErr::Corrupt {
    expected: 4,
    actual: u32::try_from(src.len()).unwrap_or(u32::MAX),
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

impl StateEntry {
  #[inline]
  fn pack_flags(self) -> u8 {
    (self.codec.tag() & 0x03)
      | ((self.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.high_entropy_hint) << 4)
      | (u8::from(self.kind == RecordKind::Tombstone) << 5)
      | ((self.checksum.alg.tag() & 0x03) << 6)
  }

  fn encode_into(self, mut dst: &mut [u8]) {
    put_chunk(&mut dst, self.ver.epoch.0.to_le_bytes());
    put_chunk(&mut dst, self.ver.seq.to_le_bytes());
    put_chunk(&mut dst, self.ver.writer_id.to_le_bytes());
    put_chunk(&mut dst, self.ver.attempt_seq.to_le_bytes());
    put_chunk(&mut dst, self.size_byte.to_le_bytes());
    put_chunk(&mut dst, self.etag.to_le_bytes());
    put_chunk(&mut dst, self.checksum.value.to_le_bytes());
    put_chunk(&mut dst, [self.pack_flags()]);
  }

  fn decode(bytes: &[u8]) -> ObjResult<Self> {
    if bytes.len() != ENTRY_LEN {
      return Err(ObjErr::Corrupt {
        expected: ENTRY_LEN as u32,
        actual: u32::try_from(bytes.len()).unwrap_or(u32::MAX),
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

impl SlotState {
  pub(super) fn encode_into(&self, out: &mut [u8; MAX_SLOT_BYTES]) -> usize {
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
}

impl SlotRecord {
  pub(super) fn encode(&self) -> Vec<u8> {
    let mut flags = 0_u8;
    let mut total = SLOT_HEADER_LEN;
    let c_inline = if self.committed.is_some() {
      flags |= FLAG_COMMITTED;
      total += ENTRY_LEN;
      self.committed_data.as_deref()
    } else {
      None
    };
    if let Some(data) = c_inline {
      flags |= FLAG_COMMITTED_INLINE;
      total += data.len();
    }
    let p_inline = if self.prepared.is_some() {
      flags |= FLAG_PREPARED;
      total += ENTRY_LEN;
      self.prepared_data.as_deref()
    } else {
      None
    };
    if let Some(data) = p_inline {
      flags |= FLAG_PREPARED_INLINE;
      total += data.len();
    }

    let mut out = vec![0_u8; total];
    out[0] = flags;
    let mut off = SLOT_HEADER_LEN;
    if let Some(c) = self.committed {
      c.encode_into(&mut out[off..off + ENTRY_LEN]);
      off += ENTRY_LEN;
    }
    if let Some(p) = self.prepared {
      p.encode_into(&mut out[off..off + ENTRY_LEN]);
      off += ENTRY_LEN;
    }
    if let Some(data) = c_inline {
      out[off..off + data.len()].copy_from_slice(data);
      off += data.len();
    }
    if let Some(data) = p_inline {
      out[off..off + data.len()].copy_from_slice(data);
    }
    out
  }

  pub(super) fn decode(raw: &[u8]) -> ObjResult<Self> {
    if raw.is_empty() {
      return Err(ObjErr::Corrupt {
        expected: SLOT_HEADER_LEN as u32,
        actual: 0,
      });
    }
    let flags = raw[0];
    if (flags & !VALID_SLOT_FLAGS) != 0 {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(flags),
      });
    }
    let has_c = (flags & FLAG_COMMITTED) != 0;
    let has_p = (flags & FLAG_PREPARED) != 0;
    let has_c_inline = (flags & FLAG_COMMITTED_INLINE) != 0;
    let has_p_inline = (flags & FLAG_PREPARED_INLINE) != 0;
    if (has_c_inline && !has_c) || (has_p_inline && !has_p) {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(flags),
      });
    }
    let hdr_len = SLOT_HEADER_LEN + usize::from(has_c) * ENTRY_LEN + usize::from(has_p) * ENTRY_LEN;
    if raw.len() < hdr_len {
      return Err(ObjErr::Corrupt {
        expected: hdr_len as u32,
        actual: u32::try_from(raw.len()).unwrap_or(u32::MAX),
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
      let entry = StateEntry::decode(&raw[off..off + ENTRY_LEN])?;
      off += ENTRY_LEN;
      Some(entry)
    } else {
      None
    };

    let c_inline_len = if has_c_inline {
      let c = committed.ok_or(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(flags),
      })?;
      if c.kind != RecordKind::Live || c.size_byte > INLINE_META_MAX as u64 {
        return Err(ObjErr::Corrupt {
          expected: INLINE_META_MAX as u32,
          actual: u32::try_from(c.size_byte).unwrap_or(u32::MAX),
        });
      }
      c.size_byte as usize
    } else {
      0
    };
    let p_inline_len = if has_p_inline {
      let p = prepared.ok_or(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(flags),
      })?;
      if p.kind != RecordKind::Live || p.size_byte > INLINE_META_MAX as u64 {
        return Err(ObjErr::Corrupt {
          expected: INLINE_META_MAX as u32,
          actual: u32::try_from(p.size_byte).unwrap_or(u32::MAX),
        });
      }
      p.size_byte as usize
    } else {
      0
    };

    let expected = hdr_len + c_inline_len + p_inline_len;
    if raw.len() != expected {
      return Err(ObjErr::Corrupt {
        expected: u32::try_from(expected).unwrap_or(u32::MAX),
        actual: u32::try_from(raw.len()).unwrap_or(u32::MAX),
      });
    }

    let committed_data = if has_c_inline {
      let bytes = &raw[off..off + c_inline_len];
      committed
        .ok_or(ObjErr::Corrupt {
          expected: 0,
          actual: u32::from(flags),
        })?
        .checksum
        .verify(bytes)?;
      off += c_inline_len;
      Some(bytes.to_vec())
    } else {
      None
    };
    let prepared_data = if has_p_inline {
      let bytes = &raw[off..off + p_inline_len];
      prepared
        .ok_or(ObjErr::Corrupt {
          expected: 0,
          actual: u32::from(flags),
        })?
        .checksum
        .verify(bytes)?;
      Some(bytes.to_vec())
    } else {
      None
    };

    Ok(Self {
      committed,
      committed_data,
      prepared,
      prepared_data,
    })
  }

  pub(super) fn merge_from(&mut self, other: Self) {
    if let Some(c) = other.committed {
      if self.committed.is_none_or(|cur| c.ver > cur.ver) {
        self.committed = Some(c);
        self.committed_data = other.committed_data;
      } else if self.committed == Some(c)
        && self.committed_data.is_none()
        && other.committed_data.is_some()
      {
        self.committed_data = other.committed_data;
      }
    }
    if let Some(p) = other.prepared {
      if self.prepared.is_none_or(|cur| p.ver > cur.ver) {
        self.prepared = Some(p);
        self.prepared_data = other.prepared_data;
      } else if self.prepared == Some(p)
        && self.prepared_data.is_none()
        && other.prepared_data.is_some()
      {
        self.prepared_data = other.prepared_data;
      }
    }
    if let (Some(c), Some(p)) = (self.committed, self.prepared)
      && (p.ver <= c.ver || p.ver.seq <= c.ver.seq)
    {
      self.prepared = None;
      self.prepared_data = None;
    }
  }
}

#[inline]
pub(super) fn unary_etag(data: &[u8], seq: u64) -> u64 {
  hash64(data) ^ seq
}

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
  let (mut oi, mut ri) = (0_usize, 0_usize);
  while ri + 3 <= pos {
    let (b0, b1, b2) = (raw[ri], raw[ri + 1], raw[ri + 2]);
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
    let (b0, b1) = (raw[ri], raw[ri + 1]);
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
  if tok.is_empty() || tok.len() > 48 || tok.len() % 4 == 1 {
    return None;
  }
  let mut raw = [0_u8; 36];
  let mut out_pos = 0_usize;
  let (chunks, tail) = tok.as_chunks::<4>();
  for &[a, b, c, d] in chunks {
    let (v0, v1, v2, v3) = (
      B64_ORD_DEC[usize::from(a)],
      B64_ORD_DEC[usize::from(b)],
      B64_ORD_DEC[usize::from(c)],
      B64_ORD_DEC[usize::from(d)],
    );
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
      let (v0, v1) = (B64_ORD_DEC[usize::from(a)], B64_ORD_DEC[usize::from(b)]);
      if (v0 | v1) == B64_INVALID || (v1 & 0x0F) != 0 {
        return None;
      }
      raw[out_pos] = (v0 << 2) | (v1 >> 4);
      out_pos += 1;
    }
    [a, b, c] => {
      let (v0, v1, v2) = (
        B64_ORD_DEC[usize::from(a)],
        B64_ORD_DEC[usize::from(b)],
        B64_ORD_DEC[usize::from(c)],
      );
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

pub(super) fn parse_blob_key(raw: &str) -> Option<(WriteVer, &str)> {
  let rest = raw.strip_prefix(BLOB_PREFIX)?;
  let (tok, key) = rest.split_once('/')?;
  if key.is_empty() {
    return None;
  }
  Some((decode_compact_ver(tok.as_bytes())?, key))
}

pub(super) fn blob_key(logical_key: &str, ver: WriteVer) -> Result<ObjKey> {
  let (tok, tok_len) = encode_compact_ver(ver);
  let tok_str = from_utf8(&tok[..tok_len])
    .map_err(|_| Error::Server(String::from("encoded blob version token is invalid utf-8")))?;
  let raw = format!("{BLOB_PREFIX}{tok_str}/{logical_key}");
  ObjKey::parse(&raw).map_err(|err| Error::Server(format!("invalid blob key `{raw}`: {err}")))
}

pub(super) fn parse_key(raw: &str) -> Result<ObjKey> {
  ObjKey::parse(raw).map_err(|err| Error::Server(format!("invalid object key `{raw}`: {err}")))
}
