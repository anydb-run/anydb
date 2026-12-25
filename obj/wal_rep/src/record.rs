//! Versioned slot metadata, tombstones, and disjoint replica key namespaces.

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, StreamClass,
};
use anydb_spi_type::Epoch;

/// Magic header identifying an encoded `wal_rep` slot record.
const SLOT_MAGIC: [u8; 4] = *b"WREP";
/// On-replica slot encoding format version.
const SLOT_VERSION: u16 = 1;
/// Header length: magic(4) + version(2) + flags(1) + reserved(1).
const SLOT_HEADER_LEN: usize = 8;
/// Fixed encoded byte length of one [`StateEntry`].
const ENTRY_LEN: usize = 55;
/// Trailing CRC32C length.
const CRC_LEN: usize = 4;

const FLAG_COMMITTED: u8 = 1 << 0;
const FLAG_PREPARED: u8 = 1 << 1;

const META_PREFIX: &str = "m/";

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

  fn encode_into(self, out: &mut Vec<u8>) {
    out.extend_from_slice(&self.ver.epoch.0.to_le_bytes());
    out.extend_from_slice(&self.ver.seq.to_le_bytes());
    out.extend_from_slice(&self.ver.writer_id.to_le_bytes());
    out.extend_from_slice(&self.ver.attempt_seq.to_le_bytes());
    out.push(self.kind as u8);
    out.push(self.checksum.alg.tag());
    out.extend_from_slice(&self.checksum.value.to_le_bytes());
    out.extend_from_slice(&self.size_byte.to_le_bytes());
    out.extend_from_slice(&self.etag.to_le_bytes());
    let flags = (self.codec.tag() & 0x03)
      | ((self.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.high_entropy_hint) << 4);
    out.push(flags);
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

  pub(crate) fn encode(&self) -> Vec<u8> {
    let mut flags = 0_u8;
    if self.committed.is_some() {
      flags |= FLAG_COMMITTED;
    }
    if self.prepared.is_some() {
      flags |= FLAG_PREPARED;
    }
    let body_cap = SLOT_HEADER_LEN
      + usize::from(self.committed.is_some()) * ENTRY_LEN
      + usize::from(self.prepared.is_some()) * ENTRY_LEN;
    let mut out = Vec::with_capacity(body_cap + CRC_LEN);
    out.extend_from_slice(&SLOT_MAGIC);
    out.extend_from_slice(&SLOT_VERSION.to_le_bytes());
    out.push(flags);
    out.push(0);
    if let Some(c) = self.committed {
      c.encode_into(&mut out);
    }
    if let Some(p) = self.prepared {
      p.encode_into(&mut out);
    }
    let crc = Checksum::crc32c(&out).value;
    out.extend_from_slice(&crc.to_le_bytes());
    out
  }

  pub(crate) fn decode(raw: &[u8]) -> ObjResult<Self> {
    if raw.len() < SLOT_HEADER_LEN + CRC_LEN {
      return Err(ObjErr::Corrupt {
        expected: (SLOT_HEADER_LEN + CRC_LEN) as u32,
        actual: raw.len() as u32,
      });
    }
    let body_end = raw.len() - CRC_LEN;
    let body = &raw[..body_end];
    let want_crc = u32::from_le_bytes([
      raw[body_end],
      raw[body_end + 1],
      raw[body_end + 2],
      raw[body_end + 3],
    ]);
    Checksum::new(ChecksumAlg::Crc32c, want_crc).verify(body)?;
    if body[0..4] != SLOT_MAGIC {
      return Err(ObjErr::Corrupt {
        expected: u32::from_le_bytes(SLOT_MAGIC),
        actual: u32::from_le_bytes([body[0], body[1], body[2], body[3]]),
      });
    }
    let version = u16::from_le_bytes([body[4], body[5]]);
    if version != SLOT_VERSION {
      return Err(ObjErr::Corrupt {
        expected: u32::from(SLOT_VERSION),
        actual: u32::from(version),
      });
    }
    let flags = body[6];
    let reserved = body[7];
    if reserved != 0 || (flags & !(FLAG_COMMITTED | FLAG_PREPARED)) != 0 {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(flags) | (u32::from(reserved) << 8),
      });
    }
    let has_c = (flags & FLAG_COMMITTED) != 0;
    let has_p = (flags & FLAG_PREPARED) != 0;
    let expected_len =
      SLOT_HEADER_LEN + usize::from(has_c) * ENTRY_LEN + usize::from(has_p) * ENTRY_LEN;
    if body.len() != expected_len {
      return Err(ObjErr::Corrupt {
        expected: expected_len as u32,
        actual: body.len() as u32,
      });
    }
    let mut off = SLOT_HEADER_LEN;
    let committed = if has_c {
      let entry = StateEntry::decode(&body[off..off + ENTRY_LEN])?;
      off += ENTRY_LEN;
      Some(entry)
    } else {
      None
    };
    let prepared = if has_p {
      Some(StateEntry::decode(&body[off..off + ENTRY_LEN])?)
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

/// Builds the immutable version-bound payload blob key `d/{epoch}/{seq}/{writer}/{attempt}/{key}`.
pub(crate) fn blob_key(key: &ObjKey, ver: WriteVer) -> ObjResult<ObjKey> {
  let raw = format!(
    "d/{:016x}/{:016x}/{:016x}/{:016x}/{}",
    ver.epoch.0,
    ver.seq,
    ver.writer_id,
    ver.attempt_seq,
    key.as_str()
  );
  ObjKey::parse(&raw)
}
