//! Persistent object locator, tombstone, and inline-header codecs.

use core::mem::size_of;

use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjErr, StreamClass};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::{Decode, Encode};
use ihash::hash128;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout,
  little_endian::{U16, U32, U64},
};

use crate::{
  error::{PoolErr, PoolResult},
  types::{ChunkMeta, ObjLocator, POOL_ALG_EC_SIMD, entry_storage_metrics},
};

const OBJ_MAGIC: [u8; 4] = *b"POBJ";
const OBJ_VERSION: u16 = 5;
const KNOWN_STRIPE_FLAGS: u8 = 0;
const CHUNK_FLAG_HIGH_ENTROPY: u8 = 1 << 2;
const CHUNK_FLAG_MASK: u8 = 0x07;
const OBJ_FLAG_MASK: u8 = 0x1F;
const PRESENCE_INLINE: u8 = 1 << 0;
const PRESENCE_PACK_NEEDLE: u8 = 1 << 1;
const PRESENCE_MASK: u8 = PRESENCE_INLINE | PRESENCE_PACK_NEEDLE;
const DIGEST_ALG_NONE: u8 = 0;
const DIGEST_ALG_IHASH128: u8 = 1;

/// Aligned 112-byte self-verifying object entry header (`POBJ` v5, `7 * 16B`).
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
#[repr(C)]
struct ObjHeadV5 {
  magic: [u8; 4],
  version: U16,
  alg_id: u8,
  digest_alg: u8,
  compat_flags: U16,
  incompat_flags: U16,
  stripe_flags: u8,
  kind: u8,
  data_cnt: u8,
  parity_cnt: u8,
  flags: u8,
  presence: u8,
  reserved0: [u8; 2],
  stripe_byte: U32,
  orig_len: U64,
  obj_version: U64,
  inline_len: U64,
  pack_needle_bytes: U64,
  stored_bytes: U64,
  phys_bytes: U64,
  content_digest: [u8; 16],
  body_len: U32,
  body_crc32c: U32,
  reserved1: [u8; 12],
  head_crc32c: U32,
}

/// Fixed header length shared with `stats` prefix probes.
pub(crate) const OBJ_HEAD_LEN: usize = size_of::<ObjHeadV5>();
const OBJ_HEAD_CRC_OFF: usize = OBJ_HEAD_LEN - size_of::<U32>();
const _: () = assert!(OBJ_HEAD_LEN == 112);

/// Entry kind stored in the persistent object version catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum EntryKind {
  Live = 1,
  Tombstone = 2,
}

impl EntryKind {
  fn from_tag(tag: u8) -> PoolResult<Self> {
    match tag {
      1 => Ok(Self::Live),
      2 => Ok(Self::Tombstone),
      other => Err(PoolErr::Obj(ObjErr::Protocol(
        format!("unknown pool entry kind tag {other}").into(),
      ))),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
struct EncodedChunkRow {
  raw_len: u32,
  stored_len: u32,
  stored_crc32c: u32,
  flags: u8,
}

/// Variable `icode` body carrying non-head scalar fields, chunk rows, and inline payload.
#[derive(Encode)]
struct EncodedObjEntryView<'a> {
  pool_id: u32,
  set_id: u32,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  chunks: &'a [EncodedChunkRow],
  inline_data: Option<&'a [u8]>,
  chunk_tiers: Option<Vec<(u16, u32)>>,
}

#[derive(Decode)]
struct EncodedObjEntry {
  pool_id: u32,
  set_id: u32,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  chunks: Vec<EncodedChunkRow>,
  inline_data: Option<Vec<u8>>,
  chunk_tiers: Option<Vec<(u16, u32)>>,
}

/// Decoded fixed-header metadata shared by prefix probes and full entry decoding.
struct DecodedObjHead {
  kind: EntryKind,
  profile: EcProfile,
  orig_len: u64,
  version: u64,
  flags: u8,
  inline_len: Option<usize>,
  pack_needle_bytes: Option<u64>,
  stored_bytes: u64,
  phys_bytes: u64,
  alg_id: u8,
  incompat_flags: u32,
  stripe_flags: u8,
  body_len: usize,
  body_crc32c: u32,
}

/// Persisted object locator + per-chunk pipeline metadata committed at a specific version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedObjEntry {
  pub(crate) kind: EntryKind,
  pub(crate) loc: ObjLocator,
  pub(crate) chunks: Vec<ChunkMeta>,
  pub(crate) pack_needle_bytes: Option<u64>,
  pub(crate) alg_id: u8,
  pub(crate) incompat_flags: u32,
  pub(crate) stripe_flags: u8,
  pub(crate) inline_data: Option<Vec<u8>>,
}

impl PersistedObjEntry {
  pub(crate) fn encode(&self) -> PoolResult<Vec<u8>> {
    let flags = (self.loc.codec.tag() & 0x03)
      | ((self.loc.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.loc.high_entropy_hint) << 4);
    let has_tier_ext = self.chunks.iter().any(|c| c.tier_id != 0 || c.dict_id != 0);
    let chunk_tiers =
      has_tier_ext.then(|| self.chunks.iter().map(|c| (c.tier_id, c.dict_id)).collect());
    let chunks: Vec<EncodedChunkRow> = self
      .chunks
      .iter()
      .map(|c| EncodedChunkRow {
        raw_len: c.raw_len,
        stored_len: c.stored_len,
        stored_crc32c: c.stored_crc32c,
        flags: (c.codec.tag() & 0x03)
          | if c.high_entropy_hint {
            CHUNK_FLAG_HIGH_ENTROPY
          } else {
            0
          },
      })
      .collect();
    let inline_len = self.inline_data.as_ref().map(Vec::len);
    let (stored_bytes, phys_bytes) =
      entry_storage_metrics(self.loc.profile, &self.chunks, inline_len);
    let presence = (if inline_len.is_some() {
      PRESENCE_INLINE
    } else {
      0
    }) | (if self.pack_needle_bytes.is_some() {
      PRESENCE_PACK_NEEDLE
    } else {
      0
    });
    let (digest_alg, content_digest) = if let Some(ref bytes) = self.inline_data {
      (DIGEST_ALG_IHASH128, hash128(bytes).to_le_bytes())
    } else if self.kind == EntryKind::Tombstone {
      (DIGEST_ALG_NONE, [0_u8; 16])
    } else {
      let mut seed = [0_u8; 20];
      seed[0..8].copy_from_slice(&self.loc.etag.to_le_bytes());
      seed[8..16].copy_from_slice(&self.loc.orig_len.to_le_bytes());
      seed[16..20].copy_from_slice(&self.loc.checksum.value.to_le_bytes());
      (DIGEST_ALG_IHASH128, hash128(&seed).to_le_bytes())
    };
    let view = EncodedObjEntryView {
      pool_id: self.loc.pool_id.0,
      set_id: self.loc.set_id.0,
      etag: self.loc.etag,
      checksum_alg: self.loc.checksum.alg.tag(),
      checksum_val: self.loc.checksum.value,
      epoch: self.loc.epoch.0,
      chunks: &chunks,
      inline_data: self.inline_data.as_deref(),
      chunk_tiers,
    };
    let payload = icode::encode(&view);
    let body_len = u32::try_from(payload.len()).map_err(|_| {
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: payload.len(),
      })
    })?;
    let body_crc32c = crc32c(&payload);
    let incompat_u16 = u16::try_from(self.incompat_flags).map_err(|_| {
      PoolErr::Obj(ObjErr::Protocol(
        format!(
          "unsupported pool entry incompat_flags={:#x}",
          self.incompat_flags
        )
        .into(),
      ))
    })?;
    let inline_len_u64 = match inline_len {
      Some(len) => u64::try_from(len).map_err(|_| {
        PoolErr::Obj(ObjErr::PayloadTooLarge {
          limit: usize::MAX,
          actual: len,
        })
      })?,
      None => 0,
    };
    let mut pack_needle = 0_u64;
    if let Some(bytes) = self.pack_needle_bytes {
      pack_needle = bytes;
    }
    let mut head = ObjHeadV5 {
      magic: OBJ_MAGIC,
      version: U16::new(OBJ_VERSION),
      alg_id: self.alg_id,
      digest_alg,
      compat_flags: U16::new(0),
      incompat_flags: U16::new(incompat_u16),
      stripe_flags: self.stripe_flags,
      kind: self.kind as u8,
      data_cnt: self.loc.profile.data_cnt,
      parity_cnt: self.loc.profile.parity_cnt,
      flags,
      presence,
      reserved0: [0_u8; 2],
      stripe_byte: U32::new(self.loc.profile.stripe_byte),
      orig_len: U64::new(self.loc.orig_len),
      obj_version: U64::new(self.loc.version),
      inline_len: U64::new(inline_len_u64),
      pack_needle_bytes: U64::new(pack_needle),
      stored_bytes: U64::new(stored_bytes),
      phys_bytes: U64::new(phys_bytes),
      content_digest,
      body_len: U32::new(body_len),
      body_crc32c: U32::new(body_crc32c),
      reserved1: [0_u8; 12],
      head_crc32c: U32::new(0),
    };
    let head_crc = crc32c(&head.as_bytes()[..OBJ_HEAD_CRC_OFF]);
    head.head_crc32c = U32::new(head_crc);
    let mut out = Vec::with_capacity(OBJ_HEAD_LEN + payload.len());
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let head = decode_obj_head(raw)?;
    let expected_total = OBJ_HEAD_LEN.saturating_add(head.body_len);
    if raw.len() != expected_total {
      let mut expected = u32::MAX;
      if let Ok(v) = u32::try_from(expected_total) {
        expected = v;
      }
      let mut actual = u32::MAX;
      if let Ok(v) = u32::try_from(raw.len()) {
        actual = v;
      }
      return Err(PoolErr::Obj(ObjErr::Corrupt { expected, actual }));
    }
    let payload = &raw[OBJ_HEAD_LEN..];
    let actual_body_crc = crc32c(payload);
    if actual_body_crc != head.body_crc32c {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: head.body_crc32c,
        actual: actual_body_crc,
      }));
    }
    let wire: EncodedObjEntry = icode::decode_exact(payload).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(OBJ_VERSION),
        actual: 0,
      })
    })?;
    if head.kind == EntryKind::Tombstone && !wire.chunks.is_empty() {
      let mut actual = u32::MAX;
      if let Ok(v) = u32::try_from(wire.chunks.len()) {
        actual = v;
      }
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: 0,
        actual,
      }));
    }
    if let Some(ref tiers) = wire.chunk_tiers
      && tiers.len() != wire.chunks.len()
    {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: wire.chunks.len() as u32,
        actual: tiers.len() as u32,
      }));
    }
    let alg = ChecksumAlg::from_tag(wire.checksum_alg)?;
    let codec = CodecKind::from_tag(head.flags & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(head.flags),
    }))?;
    let stream_class =
      StreamClass::from_tag((head.flags >> 2) & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: u32::from(head.flags),
      }))?;
    let high_entropy_hint = (head.flags & 0x10) != 0;
    let mut chunks = Vec::with_capacity(wire.chunks.len());
    for (idx, row) in wire.chunks.into_iter().enumerate() {
      if (row.flags & !CHUNK_FLAG_MASK) != 0 {
        return Err(PoolErr::Obj(ObjErr::Corrupt {
          expected: 0,
          actual: u32::from(row.flags),
        }));
      }
      let chunk_codec =
        CodecKind::from_tag(row.flags & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
          expected: 0,
          actual: u32::from(row.flags),
        }))?;
      let (tier_id, dict_id) = wire.chunk_tiers.as_ref().map_or((0, 0), |tiers| tiers[idx]);
      chunks.push(ChunkMeta {
        raw_len: row.raw_len,
        stored_len: row.stored_len,
        stored_crc32c: row.stored_crc32c,
        codec: chunk_codec,
        high_entropy_hint: (row.flags & CHUNK_FLAG_HIGH_ENTROPY) != 0,
        tier_id,
        dict_id,
      });
    }
    let actual_inline_len = wire.inline_data.as_ref().map_or(0, Vec::len) as u32;
    let inline_data = match (head.inline_len, wire.inline_data) {
      (Some(len), Some(bytes)) if bytes.len() == len => Some(bytes),
      (None, None) => None,
      _ => {
        return Err(PoolErr::Obj(ObjErr::Corrupt {
          expected: head.inline_len.unwrap_or(0) as u32,
          actual: actual_inline_len,
        }));
      }
    };

    Ok(Self {
      kind: head.kind,
      loc: ObjLocator {
        pool_id: PoolId(wire.pool_id),
        set_id: SetId(wire.set_id),
        profile: head.profile,
        orig_len: head.orig_len,
        etag: wire.etag,
        checksum: Checksum::new(alg, wire.checksum_val),
        epoch: Epoch(wire.epoch),
        version: head.version,
        codec,
        high_entropy_hint,
        stream_class,
      },
      chunks,
      pack_needle_bytes: head.pack_needle_bytes,
      alg_id: head.alg_id,
      incompat_flags: head.incompat_flags,
      stripe_flags: head.stripe_flags,
      inline_data,
    })
  }
}

/// Lightweight persisted object entry metadata that omits inline payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedObjEntryHead {
  pub(crate) kind: EntryKind,
  pub(crate) profile: EcProfile,
  pub(crate) orig_len: u64,
  pub(crate) version: u64,
  pub(crate) pack_needle_bytes: Option<u64>,
  pub(crate) inline_len: Option<usize>,
  pub(crate) stored_bytes: u64,
  pub(crate) phys_bytes: u64,
}

const fn head_corrupt() -> PoolErr {
  PoolErr::Obj(ObjErr::Corrupt {
    expected: 0,
    actual: 0,
  })
}

fn decode_obj_head(raw: &[u8]) -> PoolResult<DecodedObjHead> {
  if raw.len() < OBJ_HEAD_LEN {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: OBJ_HEAD_LEN as u32,
      actual: raw.len() as u32,
    }));
  }
  let hdr = ObjHeadV5::read_from_bytes(&raw[..OBJ_HEAD_LEN]).map_err(|_| head_corrupt())?;
  let stored_crc = hdr.head_crc32c.get();
  let actual_crc = crc32c(&raw[..OBJ_HEAD_CRC_OFF]);
  if stored_crc != actual_crc {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: stored_crc,
      actual: actual_crc,
    }));
  }
  if hdr.magic != OBJ_MAGIC {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: u32::from_le_bytes(OBJ_MAGIC),
      actual: u32::from_le_bytes(hdr.magic),
    }));
  }
  let ver = hdr.version.get();
  if ver != OBJ_VERSION {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: u32::from(OBJ_VERSION),
      actual: u32::from(ver),
    }));
  }
  let alg_id = hdr.alg_id;
  let incompat_flags = u32::from(hdr.incompat_flags.get());
  let stripe_flags = hdr.stripe_flags;
  if incompat_flags != 0 || alg_id != POOL_ALG_EC_SIMD || (stripe_flags & !KNOWN_STRIPE_FLAGS) != 0
  {
    return Err(PoolErr::Obj(ObjErr::Protocol(
      format!(
        "unsupported pool entry alg_id={alg_id} incompat_flags={incompat_flags:#x} stripe_flags={stripe_flags:#x}"
      )
      .into(),
    )));
  }
  if hdr.reserved0 != [0_u8; 2]
    || hdr.reserved1 != [0_u8; 12]
    || (hdr.digest_alg != DIGEST_ALG_NONE && hdr.digest_alg != DIGEST_ALG_IHASH128)
  {
    return Err(head_corrupt());
  }
  let flags = hdr.flags;
  if (flags & !OBJ_FLAG_MASK) != 0 {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(flags),
    }));
  }
  let presence = hdr.presence;
  if (presence & !PRESENCE_MASK) != 0 {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(presence),
    }));
  }
  let kind = EntryKind::from_tag(hdr.kind)?;
  match kind {
    EntryKind::Live => {
      if hdr.digest_alg != DIGEST_ALG_IHASH128 {
        return Err(PoolErr::Obj(ObjErr::Corrupt {
          expected: u32::from(DIGEST_ALG_IHASH128),
          actual: u32::from(hdr.digest_alg),
        }));
      }
    }
    EntryKind::Tombstone => {
      if hdr.digest_alg != DIGEST_ALG_NONE
        || presence != 0
        || hdr.content_digest != [0_u8; 16]
        || hdr.orig_len.get() != 0
        || hdr.stored_bytes.get() != 0
        || hdr.phys_bytes.get() != 0
      {
        return Err(head_corrupt());
      }
    }
  }
  let inline_len = if (presence & PRESENCE_INLINE) != 0 {
    let raw_len = hdr.inline_len.get();
    Some(usize::try_from(raw_len).map_err(|_| head_corrupt())?)
  } else {
    if hdr.inline_len.get() != 0 {
      return Err(head_corrupt());
    }
    None
  };
  let pack_needle_bytes = if (presence & PRESENCE_PACK_NEEDLE) != 0 {
    Some(hdr.pack_needle_bytes.get())
  } else {
    if hdr.pack_needle_bytes.get() != 0 {
      return Err(head_corrupt());
    }
    None
  };
  let body_len = usize::try_from(hdr.body_len.get()).map_err(|_| head_corrupt())?;
  Ok(DecodedObjHead {
    kind,
    profile: EcProfile {
      data_cnt: hdr.data_cnt,
      parity_cnt: hdr.parity_cnt,
      stripe_byte: hdr.stripe_byte.get(),
    },
    orig_len: hdr.orig_len.get(),
    version: hdr.obj_version.get(),
    flags,
    inline_len,
    pack_needle_bytes,
    stored_bytes: hdr.stored_bytes.get(),
    phys_bytes: hdr.phys_bytes.get(),
    alg_id,
    incompat_flags,
    stripe_flags,
    body_len,
    body_crc32c: hdr.body_crc32c.get(),
  })
}

impl PersistedObjEntryHead {
  pub(crate) fn from_entry(entry: &PersistedObjEntry) -> Self {
    let inline_len = entry.inline_data.as_ref().map(Vec::len);
    let (stored_bytes, phys_bytes) =
      entry_storage_metrics(entry.loc.profile, &entry.chunks, inline_len);
    Self {
      kind: entry.kind,
      profile: entry.loc.profile,
      orig_len: entry.loc.orig_len,
      version: entry.loc.version,
      pack_needle_bytes: entry.pack_needle_bytes,
      inline_len,
      stored_bytes,
      phys_bytes,
    }
  }

  /// Decodes the validated fixed header from a leading prefix without reading the variable body.
  pub(crate) fn decode_inline_prefix(raw: &[u8]) -> PoolResult<Option<Self>> {
    if raw.len() < OBJ_HEAD_LEN {
      return Ok(None);
    }
    let head = decode_obj_head(raw)?;
    Ok(Some(Self {
      kind: head.kind,
      profile: head.profile,
      orig_len: head.orig_len,
      version: head.version,
      pack_needle_bytes: head.pack_needle_bytes,
      inline_len: head.inline_len,
      stored_bytes: head.stored_bytes,
      phys_bytes: head.phys_bytes,
    }))
  }
}
