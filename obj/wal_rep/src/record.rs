//! Versioned slot metadata, tombstones, and disjoint replica key namespaces.

use core::mem::size_of;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, StreamClass,
};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use ihash::hash128;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout,
  little_endian::{U16, U32, U64},
};

mod blob_key;

pub use blob_key::{BLOB_PREFIX, blob_key, blob_key_str, parse_blob_key};
pub(crate) use blob_key::{meta_key, meta_prefix, strip_meta_key};

/// Maximum payload size in bytes inlined directly into `m/{key}` slot records.
pub const INLINE_META_MAX: usize = 4096;

const WRS2_MAGIC: [u8; 4] = *b"WRS2";
const WRS2_VERSION: u16 = 2;
/// 16-byte aligned slot header (`WRS2`).
const SLOT_HEADER_LEN: usize = size_of::<Wrs2SlotHdr>();
const SLOT_HDR_CRC_OFF: usize = SLOT_HEADER_LEN - size_of::<U32>();
/// Fixed 80-byte aligned self-verifying slot entry (`5 * 16B`).
const ENTRY_LEN: usize = size_of::<Wrs2Entry>();
const ENTRY_CRC_OFF: usize = ENTRY_LEN - size_of::<U32>();
const DIGEST_ALG_NONE: u8 = 0;
const DIGEST_ALG_IHASH128: u8 = 1;

const FLAG_COMMITTED: u8 = 1 << 0;
const FLAG_PREPARED: u8 = 1 << 1;
const FLAG_COMMITTED_INLINE: u8 = 1 << 2;
const FLAG_PREPARED_INLINE: u8 = 1 << 3;
const VALID_SLOT_FLAGS: u8 =
  FLAG_COMMITTED | FLAG_PREPARED | FLAG_COMMITTED_INLINE | FLAG_PREPARED_INLINE;
const FLAG_KIND_TOMBSTONE: u8 = 1 << 5;

const _: () = assert!(SLOT_HEADER_LEN == 16 && ENTRY_LEN == 80);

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
pub enum RecordKind {
  /// Live object entry carrying payload metadata.
  Live,
  /// Logical delete tombstone retaining version ordering.
  Tombstone,
}

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
struct Wrs2SlotHdr {
  magic: [u8; 4],
  version: U16,
  flags: u8,
  reserved: u8,
  incompat_flags: U16,
  compat_flags: U16,
  hdr_crc32c: U32,
}

#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
struct Wrs2Entry {
  epoch: U64,
  seq: U64,
  writer_id: U64,
  attempt_seq: U64,
  size_byte: U64,
  etag: U64,
  content_digest: [u8; 16],
  checksum_val: U32,
  packed_flags: u8,
  digest_alg: u8,
  reserved: [u8; 6],
  entry_crc32c: U32,
}

impl Wrs2Entry {
  fn from_slot_entry(entry: StateEntry, real_digest: Option<[u8; 16]>) -> Self {
    let (digest_alg, content_digest) = if entry.kind == RecordKind::Tombstone {
      (DIGEST_ALG_NONE, [0_u8; 16])
    } else if let Some(digest) = real_digest {
      (DIGEST_ALG_IHASH128, digest)
    } else {
      (DIGEST_ALG_NONE, [0_u8; 16])
    };
    let mut wire = Self {
      epoch: U64::new(entry.ver.epoch.0),
      seq: U64::new(entry.ver.seq),
      writer_id: U64::new(entry.ver.writer_id),
      attempt_seq: U64::new(entry.ver.attempt_seq),
      size_byte: U64::new(entry.size_byte),
      etag: U64::new(entry.etag),
      content_digest,
      checksum_val: U32::new(entry.checksum.value),
      packed_flags: entry.pack_flags(),
      digest_alg,
      reserved: [0_u8; 6],
      entry_crc32c: U32::new(0),
    };
    let crc = crc32c(&wire.as_bytes()[..ENTRY_CRC_OFF]);
    wire.entry_crc32c = U32::new(crc);
    wire
  }
}

#[inline]
fn len_u32(len: usize) -> u32 {
  u32::try_from(len).unwrap_or(u32::MAX)
}

/// Committed or prepared version descriptor persisted in `m/{key}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateEntry {
  /// Unique monotonic write version stamp.
  pub ver: WriteVer,
  /// Live payload or tombstone marker.
  pub kind: RecordKind,
  /// Uncompressed object payload byte length.
  pub size_byte: u64,
  /// Version-bound unary ETag for fast integrity verification.
  pub etag: u64,
  /// Payload integrity checksum.
  pub checksum: Checksum,
  /// Physical storage compression codec tag.
  pub codec: CodecKind,
  /// Hint indicating whether payload compression is ineffective.
  pub high_entropy_hint: bool,
  /// Workload temperature hint for downstream tiering.
  pub stream_class: StreamClass,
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

  fn encode_into(self, dst: &mut [u8], real_digest: Option<[u8; 16]>) {
    let wire = Wrs2Entry::from_slot_entry(self, real_digest);
    dst.copy_from_slice(wire.as_bytes());
  }

  fn decode_with_digest(bytes: &[u8]) -> ObjResult<(Self, Option<[u8; 16]>)> {
    if bytes.len() != ENTRY_LEN {
      return Err(ObjErr::Corrupt {
        expected: ENTRY_LEN as u32,
        actual: len_u32(bytes.len()),
      });
    }
    let wire = Wrs2Entry::read_from_bytes(bytes).map_err(|_| ObjErr::Corrupt {
      expected: ENTRY_LEN as u32,
      actual: len_u32(bytes.len()),
    })?;
    let expected_crc = wire.entry_crc32c.get();
    let actual_crc = crc32c(&bytes[..ENTRY_CRC_OFF]);
    if expected_crc != actual_crc {
      return Err(ObjErr::Corrupt {
        expected: expected_crc,
        actual: actual_crc,
      });
    }
    if wire.reserved != [0_u8; 6]
      || (wire.digest_alg != DIGEST_ALG_NONE && wire.digest_alg != DIGEST_ALG_IHASH128)
    {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(wire.digest_alg),
      });
    }
    let epoch = Epoch(wire.epoch.get());
    let seq = wire.seq.get();
    let writer_id = wire.writer_id.get();
    let attempt_seq = wire.attempt_seq.get();
    let size_byte = wire.size_byte.get();
    let etag = wire.etag.get();
    let checksum_val = wire.checksum_val.get();
    let flags = wire.packed_flags;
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
    let content_digest = match kind {
      RecordKind::Live => {
        if wire.digest_alg == DIGEST_ALG_IHASH128 {
          Some(wire.content_digest)
        } else if wire.digest_alg == DIGEST_ALG_NONE && wire.content_digest == [0_u8; 16] {
          None
        } else {
          return Err(ObjErr::Corrupt {
            expected: u32::from(DIGEST_ALG_IHASH128),
            actual: u32::from(wire.digest_alg),
          });
        }
      }
      RecordKind::Tombstone => {
        if wire.digest_alg != DIGEST_ALG_NONE
          || wire.content_digest != [0_u8; 16]
          || size_byte != 0
          || etag != 0
          || checksum_val != 0
        {
          return Err(ObjErr::Corrupt {
            expected: 0,
            actual: u32::from(wire.digest_alg),
          });
        }
        None
      }
    };
    let alg = ChecksumAlg::from_tag((flags >> 6) & 0x03)?;
    Ok((
      Self {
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
      },
      content_digest,
    ))
  }
}

/// Decoded slot state alongside optional 128-bit payload digests for committed/prepared entries.
pub(crate) struct DecodedSlot {
  pub(crate) state: SlotState,
  pub(crate) committed_digest: Option<[u8; 16]>,
  pub(crate) prepared_digest: Option<[u8; 16]>,
}

/// Monotonic two-slot state persisted for each logical key under `m/{key}`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlotState {
  /// Highest quorum-committed entry (live or tombstone). Never overwritten by a prepare.
  pub committed: Option<StateEntry>,
  /// Inline payload bytes for `committed` when stored directly inside `m/{key}`.
  pub committed_data: Option<Vec<u8>>,
  /// Optional higher prepared entry awaiting commit proof.
  pub prepared: Option<StateEntry>,
  /// Inline payload bytes for `prepared` when stored directly inside `m/{key}`.
  pub prepared_data: Option<Vec<u8>>,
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
  pub(crate) fn with_prepare_exact(
    mut self,
    entry: StateEntry,
    inline_data: Option<Vec<u8>>,
  ) -> Self {
    self.prepared = Some(entry);
    self.prepared_data = inline_data;
    self
  }

  /// Advances `committed` monotonically and drops any superseded `prepared` entry.
  pub(crate) fn with_commit(mut self, entry: StateEntry, inline_data: Option<Vec<u8>>) -> Self {
    if self.committed.is_none_or(|cur| entry.ver > cur.ver) {
      self.committed_data = inline_data.or_else(|| {
        if self.prepared == Some(entry) {
          self.prepared_data.take()
        } else {
          None
        }
      });
      self.committed = Some(entry);
    } else if self.committed == Some(entry)
      && self.committed_data.is_none()
      && inline_data.is_some()
    {
      self.committed_data = inline_data;
    }
    if let (Some(c), Some(p)) = (self.committed, self.prepared)
      && (p.ver <= c.ver || p.ver.seq <= c.ver.seq)
    {
      self.prepared = None;
      self.prepared_data = None;
    }
    self
  }

  /// Removes a prepared entry only when it matches `ver`.
  pub(crate) fn clear_prepared_if(mut self, ver: WriteVer) -> Self {
    if self.prepared.is_some_and(|p| p.ver == ver) {
      self.prepared = None;
      self.prepared_data = None;
    }
    self
  }

  /// Encodes this slot state into compact binary `m/{key}` wire format.
  pub fn encode(&self) -> Vec<u8> {
    self.encode_with_digests(None, None)
  }

  /// Encodes this slot state with optional 128-bit payload content digests for external payloads.
  pub(crate) fn encode_with_digests(
    &self,
    committed_digest: Option<[u8; 16]>,
    prepared_digest: Option<[u8; 16]>,
  ) -> Vec<u8> {
    let c_digest = committed_digest.or_else(|| {
      self
        .committed_data
        .as_deref()
        .map(|b| hash128(b).to_le_bytes())
    });
    let p_digest = prepared_digest.or_else(|| {
      self
        .prepared_data
        .as_deref()
        .map(|b| hash128(b).to_le_bytes())
    });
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
    let mut hdr = Wrs2SlotHdr {
      magic: WRS2_MAGIC,
      version: U16::new(WRS2_VERSION),
      flags,
      reserved: 0,
      incompat_flags: U16::new(0),
      compat_flags: U16::new(0),
      hdr_crc32c: U32::new(0),
    };
    let hdr_crc = crc32c(&hdr.as_bytes()[..SLOT_HDR_CRC_OFF]);
    hdr.hdr_crc32c = U32::new(hdr_crc);
    out[..SLOT_HEADER_LEN].copy_from_slice(hdr.as_bytes());
    let mut off = SLOT_HEADER_LEN;
    if let Some(c) = self.committed {
      c.encode_into(&mut out[off..off + ENTRY_LEN], c_digest);
      off += ENTRY_LEN;
    }
    if let Some(p) = self.prepared {
      p.encode_into(&mut out[off..off + ENTRY_LEN], p_digest);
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

  /// Decodes and validates a binary `m/{key}` slot record including aligned CRCs and inline checksums.
  pub fn decode(raw: &[u8]) -> ObjResult<Self> {
    Self::decode_with_digests(raw).map(|decoded| decoded.state)
  }

  /// Decodes a binary `m/{key}` slot record alongside its optional 128-bit `committed` and
  /// `prepared` content digests.
  pub(crate) fn decode_with_digests(raw: &[u8]) -> ObjResult<DecodedSlot> {
    if raw.len() < SLOT_HEADER_LEN {
      return Err(ObjErr::Corrupt {
        expected: SLOT_HEADER_LEN as u32,
        actual: len_u32(raw.len()),
      });
    }
    let hdr =
      Wrs2SlotHdr::read_from_bytes(&raw[..SLOT_HEADER_LEN]).map_err(|_| ObjErr::Corrupt {
        expected: SLOT_HEADER_LEN as u32,
        actual: len_u32(raw.len()),
      })?;
    let expected_hdr_crc = hdr.hdr_crc32c.get();
    let actual_hdr_crc = crc32c(&raw[..SLOT_HDR_CRC_OFF]);
    if expected_hdr_crc != actual_hdr_crc {
      return Err(ObjErr::Corrupt {
        expected: expected_hdr_crc,
        actual: actual_hdr_crc,
      });
    }
    if hdr.magic != WRS2_MAGIC {
      return Err(ObjErr::Corrupt {
        expected: u32::from_le_bytes(WRS2_MAGIC),
        actual: u32::from_le_bytes(hdr.magic),
      });
    }
    let ver = hdr.version.get();
    if ver != WRS2_VERSION {
      return Err(ObjErr::Corrupt {
        expected: u32::from(WRS2_VERSION),
        actual: u32::from(ver),
      });
    }
    let incompat = hdr.incompat_flags.get();
    if incompat != 0 {
      return Err(ObjErr::Protocol(
        format!("unsupported WRS2 incompat_flags={incompat:#x}").into(),
      ));
    }
    if hdr.reserved != 0 {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(hdr.reserved),
      });
    }
    let flags = hdr.flags;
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
        actual: len_u32(raw.len()),
      });
    }
    let mut off = SLOT_HEADER_LEN;
    let (committed, committed_digest) = if has_c {
      let (entry, digest) = StateEntry::decode_with_digest(&raw[off..off + ENTRY_LEN])?;
      off += ENTRY_LEN;
      (Some(entry), digest)
    } else {
      (None, None)
    };
    let (prepared, prepared_digest) = if has_p {
      let (entry, digest) = StateEntry::decode_with_digest(&raw[off..off + ENTRY_LEN])?;
      off += ENTRY_LEN;
      (Some(entry), digest)
    } else {
      (None, None)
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

    let expected_len = hdr_len + c_inline_len + p_inline_len;
    if raw.len() != expected_len {
      return Err(ObjErr::Corrupt {
        expected: len_u32(expected_len),
        actual: len_u32(raw.len()),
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
      if let Some(want_digest) = committed_digest {
        let actual_digest = hash128(bytes).to_le_bytes();
        if actual_digest != want_digest {
          return Err(ObjErr::Corrupt {
            expected: u32::from_le_bytes([
              want_digest[0],
              want_digest[1],
              want_digest[2],
              want_digest[3],
            ]),
            actual: u32::from_le_bytes([
              actual_digest[0],
              actual_digest[1],
              actual_digest[2],
              actual_digest[3],
            ]),
          });
        }
      }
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
      if let Some(want_digest) = prepared_digest {
        let actual_digest = hash128(bytes).to_le_bytes();
        if actual_digest != want_digest {
          return Err(ObjErr::Corrupt {
            expected: u32::from_le_bytes([
              want_digest[0],
              want_digest[1],
              want_digest[2],
              want_digest[3],
            ]),
            actual: u32::from_le_bytes([
              actual_digest[0],
              actual_digest[1],
              actual_digest[2],
              actual_digest[3],
            ]),
          });
        }
      }
      Some(bytes.to_vec())
    } else {
      None
    };

    Ok(DecodedSlot {
      state: Self {
        committed,
        committed_data,
        prepared,
        prepared_data,
      },
      committed_digest,
      prepared_digest,
    })
  }

  /// Monotonically merges `other` slot state into `self`, preserving inline payloads and pruning
  /// any superseded `prepared` entry.
  pub fn merge_from(&mut self, other: Self) {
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

/// Projects a 128-bit content digest and sequence counter into a deterministic 64-bit ETag.
#[inline]
pub(crate) fn digest_etag(content_digest: [u8; 16], seq: u64) -> u64 {
  u64::from_le_bytes([
    content_digest[0],
    content_digest[1],
    content_digest[2],
    content_digest[3],
    content_digest[4],
    content_digest[5],
    content_digest[6],
    content_digest[7],
  ]) ^ seq
}

/// Computes the deterministic version-bound unary ETag for `data` at sequence `seq`.
#[inline]
pub fn unary_etag(data: &[u8], seq: u64) -> u64 {
  digest_etag(hash128(data).to_le_bytes(), seq)
}

/// Merges one replica's committed [`StateEntry`] and optional inline payload into `best`/`holder_li`,
/// rejecting same-version metadata or inline payload conflicts across replicas.
pub(crate) fn merge_committed_vote(
  best: &mut Option<StateEntry>,
  best_data: &mut Option<Vec<u8>>,
  holder_li: &mut Vec<usize>,
  replica: usize,
  entry: StateEntry,
  incoming_data: Option<Vec<u8>>,
) -> ObjResult<()> {
  if best.is_none_or(|cur| entry.ver > cur.ver) {
    *best = Some(entry);
    *best_data = incoming_data;
    holder_li.clear();
    holder_li.push(replica);
  } else if best.is_some_and(|cur| entry.ver == cur.ver) {
    if *best != Some(entry) {
      return Err(ObjErr::Protocol(
        "conflicting committed replica records".into(),
      ));
    }
    if let (Some(existing), Some(incoming)) = (best_data.as_ref(), incoming_data.as_ref())
      && existing != incoming
    {
      return Err(ObjErr::Protocol(
        "conflicting committed inline replica payloads".into(),
      ));
    }
    if best_data.is_none() && incoming_data.is_some() {
      *best_data = incoming_data;
    }
    holder_li.push(replica);
  }
  Ok(())
}
