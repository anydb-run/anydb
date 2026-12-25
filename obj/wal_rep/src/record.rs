//! Versioned slot metadata, tombstones, and disjoint replica key namespaces.

use core::str::from_utf8;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, StreamClass,
};
use anydb_spi_type::Epoch;

/// Compact 1-byte header: bit flags for present slots (no redundant WREP shell or outer CRC).
const SLOT_HEADER_LEN: usize = 1;
/// Fixed encoded byte length of one [`StateEntry`].
const ENTRY_LEN: usize = 55;
/// Maximum stack buffer size needed to encode any [`SlotState`].
pub(crate) const MAX_SLOT_BYTES: usize = SLOT_HEADER_LEN + ENTRY_LEN * 2;

const FLAG_COMMITTED: u8 = 1 << 0;
const FLAG_PREPARED: u8 = 1 << 1;

const META_PREFIX: &str = "m/";
const B64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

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
#[repr(u8)]
pub(crate) enum RecordKind {
  Live = 1,
  Tombstone = 2,
}

impl RecordKind {
  fn from_tag(tag: u8) -> ObjResult<Self> {
    match tag {
      1 => Ok(Self::Live),
      2 => Ok(Self::Tombstone),
      other => Err(ObjErr::Protocol(
        format!("unknown wal_rep record kind tag {other}").into(),
      )),
    }
  }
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

  fn encode_into(self, dst: &mut [u8]) {
    dst[0..8].copy_from_slice(&self.ver.epoch.0.to_le_bytes());
    dst[8..16].copy_from_slice(&self.ver.seq.to_le_bytes());
    dst[16..24].copy_from_slice(&self.ver.writer_id.to_le_bytes());
    dst[24..32].copy_from_slice(&self.ver.attempt_seq.to_le_bytes());
    dst[32] = self.kind as u8;
    dst[33] = self.checksum.alg.tag();
    dst[34..38].copy_from_slice(&self.checksum.value.to_le_bytes());
    dst[38..46].copy_from_slice(&self.size_byte.to_le_bytes());
    dst[46..54].copy_from_slice(&self.etag.to_le_bytes());
    dst[54] = (self.codec.tag() & 0x03)
      | ((self.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.high_entropy_hint) << 4);
  }

  fn decode(bytes: &[u8]) -> ObjResult<Self> {
    if bytes.len() != ENTRY_LEN {
      return Err(ObjErr::Corrupt {
        expected: ENTRY_LEN as u32,
        actual: bytes.len() as u32,
      });
    }
    let epoch = Epoch(u64::from_le_bytes([
      bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]));
    let seq = u64::from_le_bytes([
      bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ]);
    let writer_id = u64::from_le_bytes([
      bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23],
    ]);
    let attempt_seq = u64::from_le_bytes([
      bytes[24], bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30], bytes[31],
    ]);
    let kind = RecordKind::from_tag(bytes[32])?;
    let alg = ChecksumAlg::from_tag(bytes[33])?;
    let checksum_val = u32::from_le_bytes([bytes[34], bytes[35], bytes[36], bytes[37]]);
    let size_byte = u64::from_le_bytes([
      bytes[38], bytes[39], bytes[40], bytes[41], bytes[42], bytes[43], bytes[44], bytes[45],
    ]);
    let etag = u64::from_le_bytes([
      bytes[46], bytes[47], bytes[48], bytes[49], bytes[50], bytes[51], bytes[52], bytes[53],
    ]);
    let flags = bytes[54];
    let codec = CodecKind::from_tag(flags & 0x03).ok_or(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(flags),
    })?;
    let stream_class = StreamClass::from_tag((flags >> 2) & 0x03).ok_or(ObjErr::Corrupt {
      expected: 1,
      actual: u32::from(flags),
    })?;
    let high_entropy_hint = (flags & 0x10) != 0;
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
      && p.ver <= c.ver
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

#[inline]
fn min_le_len(v: u64) -> usize {
  (64_u32.saturating_sub(v.leading_zeros()) as usize).div_ceil(8)
}

fn encode_compact_ver(ver: WriteVer) -> ([u8; 46], usize) {
  let vals = [ver.epoch.0, ver.seq, ver.writer_id, ver.attempt_seq];
  let w0 = min_le_len(vals[0]);
  let w1 = min_le_len(vals[1]);
  let w2 = min_le_len(vals[2]);
  let w3 = min_le_len(vals[3]);

  let mut raw = [0_u8; 34];
  raw[0] = (w0 as u8) | ((w1 as u8) << 4);
  raw[1] = (w2 as u8) | ((w3 as u8) << 4);
  let mut pos = 2_usize;
  for (val, w) in vals.into_iter().zip([w0, w1, w2, w3]) {
    let le = val.to_le_bytes();
    raw[pos..pos + w].copy_from_slice(&le[..w]);
    pos += w;
  }

  let mut out = [0_u8; 46];
  let mut oi = 0_usize;
  let mut ri = 0_usize;
  while ri + 3 <= pos {
    let b0 = raw[ri];
    let b1 = raw[ri + 1];
    let b2 = raw[ri + 2];
    out[oi] = B64_URL[usize::from(b0 >> 2)];
    out[oi + 1] = B64_URL[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    out[oi + 2] = B64_URL[usize::from(((b1 & 0x0F) << 2) | (b2 >> 6))];
    out[oi + 3] = B64_URL[usize::from(b2 & 0x3F)];
    ri += 3;
    oi += 4;
  }
  let rem = pos - ri;
  if rem == 1 {
    let b0 = raw[ri];
    out[oi] = B64_URL[usize::from(b0 >> 2)];
    out[oi + 1] = B64_URL[usize::from((b0 & 0x03) << 4)];
    oi += 2;
  } else if rem == 2 {
    let b0 = raw[ri];
    let b1 = raw[ri + 1];
    out[oi] = B64_URL[usize::from(b0 >> 2)];
    out[oi + 1] = B64_URL[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    out[oi + 2] = B64_URL[usize::from((b1 & 0x0F) << 2)];
    oi += 3;
  }
  (out, oi)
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
  raw.push_str("d/");
  raw.push_str(tok_str);
  raw.push('/');
  raw.push_str(key.as_str());
  ObjKey::parse(&raw)
}
