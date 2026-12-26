//! Persistent CRC32C-framed topology and chunked object locator/tombstone codecs.

use anydb_obj_ec::EcProfile;
use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, StreamClass};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use icode::{Decode, Encode};

use crate::{
  error::{PoolErr, PoolResult},
  types::{ChunkMeta, ObjLocator, POOL_ALG_EC_SIMD, PoolState},
};

const TOPO_MAGIC: [u8; 4] = *b"PTOP";
const TOPO_VERSION: u16 = 2;
const OBJ_MAGIC: [u8; 4] = *b"POBJ";
const OBJ_VERSION: u16 = 4;
const STATS_MAGIC: [u8; 4] = *b"PSTA";
const STATS_VERSION: u16 = 2;
const KNOWN_STRIPE_FLAGS: u8 = 0;
const CHUNK_FLAG_HIGH_ENTROPY: u8 = 1 << 2;
const CHUNK_FLAG_MASK: u8 = 0x07;
const OBJ_FLAG_MASK: u8 = 0x1F;

const HEAD_KEY: &str = "sys/pool/topo/head";
const STATS_AUX_KEY: &str = "sys/pool/stats/aux";
pub(crate) const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
pub(crate) const OBJ_LIST_PREFIX: &str = "sys/pool/list/";
const OBJ_LIST_SEP: char = '\x01';
pub(crate) const OBJ_LIST_CURSOR_SEP: char = '\x02';
const LIST_SUMMARY_VERSION: u8 = 1;
const LIST_SUMMARY_RAW_LEN: usize = 39;
const LIST_SUMMARY_B64_LEN: usize = 52;

const COMPACT_SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
const COMPACT_B64: &[u8; 64] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";

/// Appends an order-preserving, prefix-free compact ASCII integer into `out`.
///
/// Values `0..37` take 1 byte in `[-0-9A-Z]`; larger values emit a length tag
/// in `'a'..='k'` (`1..=11` digits) followed by big-endian base-64 digits from
/// [`COMPACT_B64`], preserving unsigned numeric order and `ObjKey` validity.
fn push_compact_u64(out: &mut String, mut v: u64) {
  if v < COMPACT_SMALL.len() as u64 {
    out.push(char::from(COMPACT_SMALL[v as usize]));
    return;
  }
  let mut buf = [0_u8; 11];
  let mut len = 0_usize;
  while v > 0 {
    buf[len] = COMPACT_B64[(v & 63) as usize];
    v >>= 6;
    len += 1;
  }
  out.push(char::from(b'a' + (len as u8 - 1)));
  for &b in buf[..len].iter().rev() {
    out.push(char::from(b));
  }
}

pub(crate) fn topo_head_key() -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(HEAD_KEY)?)
}

pub(crate) fn stats_aux_key() -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(STATS_AUX_KEY)?)
}

pub(crate) fn topo_gen_key(cluster_gen: u64) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!(
    "sys/pool/topo/g/{cluster_gen:016x}"
  ))?)
}

pub(crate) fn obj_entry_key(key: &ObjKey) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!(
    "{OBJ_ENTRY_PREFIX}{}",
    key.as_str()
  ))?)
}

/// Compact fixed-width logical object summary decoded directly from a `sys/pool/list/` key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjListSummary {
  pub(crate) orig_len: u64,
  pub(crate) etag: u64,
  pub(crate) checksum: Checksum,
  pub(crate) epoch: Epoch,
  pub(crate) version: u64,
  pub(crate) codec: CodecKind,
  pub(crate) high_entropy_hint: bool,
  pub(crate) stream_class: StreamClass,
}

fn b64_val(b: u8) -> Option<u32> {
  match b {
    b'-' => Some(0),
    b'0'..=b'9' => Some(u32::from(b - b'0') + 1),
    b'A'..=b'Z' => Some(u32::from(b - b'A') + 11),
    b'_' => Some(37),
    b'a'..=b'z' => Some(u32::from(b - b'a') + 38),
    _ => None,
  }
}

pub(crate) fn obj_list_key(key: &ObjKey, loc: &ObjLocator) -> PoolResult<ObjKey> {
  let flags = (loc.codec.tag() & 0x03)
    | ((loc.stream_class.tag() & 0x03) << 2)
    | (u8::from(loc.high_entropy_hint) << 4);
  let mut raw = [0_u8; LIST_SUMMARY_RAW_LEN];
  raw[0] = LIST_SUMMARY_VERSION;
  raw[1] = flags;
  raw[2] = loc.checksum.alg.tag();
  raw[3..7].copy_from_slice(&loc.checksum.value.to_le_bytes());
  raw[7..15].copy_from_slice(&loc.orig_len.to_le_bytes());
  raw[15..23].copy_from_slice(&loc.etag.to_le_bytes());
  raw[23..31].copy_from_slice(&loc.epoch.0.to_le_bytes());
  raw[31..39].copy_from_slice(&loc.version.to_le_bytes());

  let mut key_str =
    String::with_capacity(OBJ_LIST_PREFIX.len() + key.as_str().len() + 1 + LIST_SUMMARY_B64_LEN);
  key_str.push_str(OBJ_LIST_PREFIX);
  key_str.push_str(key.as_str());
  key_str.push(OBJ_LIST_SEP);
  for chunk in raw.as_chunks::<3>().0 {
    let v = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
    key_str.push(char::from(COMPACT_B64[((v >> 18) & 63) as usize]));
    key_str.push(char::from(COMPACT_B64[((v >> 12) & 63) as usize]));
    key_str.push(char::from(COMPACT_B64[((v >> 6) & 63) as usize]));
    key_str.push(char::from(COMPACT_B64[(v & 63) as usize]));
  }
  Ok(ObjKey::parse(&key_str)?)
}

fn decode_list_summary(encoded: &str) -> Option<ObjListSummary> {
  let bytes = encoded.as_bytes();
  if bytes.len() != LIST_SUMMARY_B64_LEN {
    return None;
  }
  let mut raw = [0_u8; LIST_SUMMARY_RAW_LEN];
  for (chunk_idx, src) in bytes.as_chunks::<4>().0.iter().enumerate() {
    let v = (b64_val(src[0])? << 18)
      | (b64_val(src[1])? << 12)
      | (b64_val(src[2])? << 6)
      | b64_val(src[3])?;
    let dst = chunk_idx * 3;
    raw[dst] = (v >> 16) as u8;
    raw[dst + 1] = (v >> 8) as u8;
    raw[dst + 2] = v as u8;
  }
  if raw[0] != LIST_SUMMARY_VERSION || (raw[1] & !OBJ_FLAG_MASK) != 0 {
    return None;
  }
  let alg = ChecksumAlg::from_tag(raw[2]).ok()?;
  let codec = CodecKind::from_tag(raw[1] & 0x03)?;
  let stream_class = StreamClass::from_tag((raw[1] >> 2) & 0x03)?;
  let high_entropy_hint = (raw[1] & 0x10) != 0;
  let checksum_val = u32::from_le_bytes([raw[3], raw[4], raw[5], raw[6]]);
  let orig_len = u64::from_le_bytes(raw[7..15].try_into().ok()?);
  let etag = u64::from_le_bytes(raw[15..23].try_into().ok()?);
  let epoch = u64::from_le_bytes(raw[23..31].try_into().ok()?);
  let version = u64::from_le_bytes(raw[31..39].try_into().ok()?);
  Some(ObjListSummary {
    orig_len,
    etag,
    checksum: Checksum::new(alg, checksum_val),
    epoch: Epoch(epoch),
    version,
    codec,
    high_entropy_hint,
    stream_class,
  })
}

pub(crate) fn parse_obj_list_key(raw_key: &str) -> Option<(&str, Option<ObjListSummary>)> {
  let rest = raw_key.strip_prefix(OBJ_LIST_PREFIX)?;
  let rb = rest.as_bytes();
  if rb.len() > LIST_SUMMARY_B64_LEN + 1 && rb[rb.len() - LIST_SUMMARY_B64_LEN - 1] == b'\x01' {
    let split = rest.len() - LIST_SUMMARY_B64_LEN - 1;
    return Some((&rest[..split], decode_list_summary(&rest[split + 1..])));
  }
  rest
    .rsplit_once(OBJ_LIST_SEP)
    .map(|(logical, _)| (logical, None))
}

pub(crate) fn make_chunk_shard_key(
  pool_id: PoolId,
  set_id: SetId,
  version: u64,
  chunk_idx: usize,
  key: &ObjKey,
  shard_idx: usize,
) -> PoolResult<ObjKey> {
  let mut raw = String::with_capacity(24 + key.as_str().len());
  raw.push('p');
  push_compact_u64(&mut raw, u64::from(pool_id.0));
  push_compact_u64(&mut raw, u64::from(set_id.0));
  push_compact_u64(&mut raw, version);
  // Chunk 0 omits the chunk index with `'o'` (while chunks >= 1 use `'c'` + compact index);
  // existing tests lock this `'o'`/`'c'` marker layout and `(pool, set, version)` order.
  if chunk_idx == 0 {
    raw.push('o');
  } else {
    raw.push('c');
    push_compact_u64(&mut raw, chunk_idx as u64);
  }
  raw.push('/');
  raw.push_str(key.as_str());
  raw.push('/');
  push_compact_u64(&mut raw, shard_idx as u64);
  Ok(ObjKey::parse(&raw)?)
}

pub(crate) fn finish_frame(mut body: Vec<u8>) -> Vec<u8> {
  let crc = crc32c(&body);
  body.extend_from_slice(&crc.to_le_bytes());
  body
}

pub(crate) fn verify_frame(raw: &[u8], magic: [u8; 4], version: u16) -> PoolResult<&[u8]> {
  if raw.len() < 10 {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: 10,
      actual: raw.len() as u32,
    }));
  }
  let body_end = raw.len() - 4;
  let body = &raw[..body_end];
  let want = u32::from_le_bytes([
    raw[body_end],
    raw[body_end + 1],
    raw[body_end + 2],
    raw[body_end + 3],
  ]);
  let actual = crc32c(body);
  if actual != want {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: want,
      actual,
    }));
  }
  if body[0..4] != magic {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: u32::from_le_bytes(magic),
      actual: u32::from_le_bytes([body[0], body[1], body[2], body[3]]),
    }));
  }
  let ver = u16::from_le_bytes([body[4], body[5]]);
  if ver != version {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: u32::from(version),
      actual: u32::from(ver),
    }));
  }
  Ok(&body[6..])
}

#[derive(Encode)]
struct EncodedSetMetaView<'a> {
  set_id: u32,
  endpoints: &'a [Box<str>],
}

#[derive(Decode)]
struct EncodedSetMeta {
  set_id: u32,
  endpoints: Vec<Box<str>>,
}

#[derive(Encode)]
struct EncodedPoolMetaView<'a> {
  pool_id: u32,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  weight: u32,
  state: u8,
  tier: &'a str,
  sets: Vec<EncodedSetMetaView<'a>>,
}

#[derive(Decode)]
struct EncodedPoolMeta {
  pool_id: u32,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  weight: u32,
  state: u8,
  tier: Box<str>,
  sets: Vec<EncodedSetMeta>,
}

#[derive(Encode)]
struct EncodedTopoView<'a> {
  cluster_gen: u64,
  max_ec_width: u16,
  pools: Vec<EncodedPoolMetaView<'a>>,
}

#[derive(Decode)]
struct EncodedTopo {
  cluster_gen: u64,
  max_ec_width: u16,
  pools: Vec<EncodedPoolMeta>,
}

/// Persisted erasure set endpoint descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedSetMeta {
  pub(crate) set_id: SetId,
  pub(crate) endpoints: Vec<Box<str>>,
}

/// Persisted pool descriptor locking `K+M`, lifecycle state, and tier label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedPoolMeta {
  pub(crate) pool_id: PoolId,
  pub(crate) profile: EcProfile,
  pub(crate) weight: u32,
  pub(crate) state: PoolState,
  pub(crate) tier: Box<str>,
  pub(crate) alg_id: u8,
  pub(crate) incompat_flags: u32,
  pub(crate) sets: Vec<PersistedSetMeta>,
}

/// Persisted cluster topology snapshot stored under `sys/pool/topo/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedTopo {
  pub(crate) cluster_gen: u64,
  pub(crate) max_ec_width: u16,
  pub(crate) pools: Vec<PersistedPoolMeta>,
}

impl PersistedTopo {
  pub(crate) fn encode(&self) -> Vec<u8> {
    let hdr_alg_id = self
      .pools
      .iter()
      .map(|p| p.alg_id)
      .find(|&a| a != POOL_ALG_EC_SIMD)
      .unwrap_or(POOL_ALG_EC_SIMD);
    let hdr_incompat = self
      .pools
      .iter()
      .fold(0_u32, |acc, p| acc | p.incompat_flags);
    let pools: Vec<EncodedPoolMetaView<'_>> = self
      .pools
      .iter()
      .map(|p| EncodedPoolMetaView {
        pool_id: p.pool_id.0,
        data_cnt: p.profile.data_cnt,
        parity_cnt: p.profile.parity_cnt,
        stripe_byte: p.profile.stripe_byte,
        weight: p.weight,
        state: p.state.tag(),
        tier: p.tier.as_ref(),
        sets: p
          .sets
          .iter()
          .map(|s| EncodedSetMetaView {
            set_id: s.set_id.0,
            endpoints: &s.endpoints,
          })
          .collect(),
      })
      .collect();
    let wire = EncodedTopoView {
      cluster_gen: self.cluster_gen,
      max_ec_width: self.max_ec_width,
      pools,
    };
    let payload = icode::encode(&wire);
    let mut out = Vec::with_capacity(6 + 5 + payload.len() + 4);
    out.extend_from_slice(&TOPO_MAGIC);
    out.extend_from_slice(&TOPO_VERSION.to_le_bytes());
    out.push(hdr_alg_id);
    out.extend_from_slice(&hdr_incompat.to_le_bytes());
    out.extend_from_slice(&payload);
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, TOPO_MAGIC, TOPO_VERSION)?;
    if body.len() < 5 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: 5,
        actual: body.len() as u32,
      }));
    }
    let hdr_alg = body[0];
    let hdr_incompat = u32::from_le_bytes([body[1], body[2], body[3], body[4]]);
    if hdr_incompat != 0 || hdr_alg != POOL_ALG_EC_SIMD {
      return Err(PoolErr::Obj(ObjErr::Protocol(
        format!("unsupported pool topo alg_id={hdr_alg} incompat_flags={hdr_incompat:#x}").into(),
      )));
    }
    let wire: EncodedTopo = icode::decode(&body[5..]).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(TOPO_VERSION),
        actual: 0,
      })
    })?;
    let mut pools = Vec::with_capacity(wire.pools.len());
    for p in wire.pools {
      let state = PoolState::from_tag(p.state)?;
      let sets = p
        .sets
        .into_iter()
        .map(|s| PersistedSetMeta {
          set_id: SetId(s.set_id),
          endpoints: s.endpoints,
        })
        .collect();
      pools.push(PersistedPoolMeta {
        pool_id: PoolId(p.pool_id),
        profile: EcProfile {
          data_cnt: p.data_cnt,
          parity_cnt: p.parity_cnt,
          stripe_byte: p.stripe_byte,
        },
        weight: p.weight,
        state,
        tier: p.tier,
        alg_id: hdr_alg,
        incompat_flags: hdr_incompat,
        sets,
      });
    }
    Ok(Self {
      cluster_gen: wire.cluster_gen,
      max_ec_width: wire.max_ec_width,
      pools,
    })
  }
}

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

#[derive(Encode)]
struct EncodedObjEntryView<'a> {
  kind: u8,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  pool_id: u32,
  set_id: u32,
  orig_len: u64,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  version: u64,
  flags: u8,
  chunks: &'a [EncodedChunkRow],
  #[icode(default)]
  pack_needle_bytes: Option<u64>,
  #[icode(default)]
  inline_data: Option<&'a [u8]>,
  #[icode(default)]
  chunk_tiers: Option<Vec<(u16, u32)>>,
}

#[derive(Decode)]
struct EncodedObjEntry {
  kind: u8,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  pool_id: u32,
  set_id: u32,
  orig_len: u64,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  version: u64,
  flags: u8,
  chunks: Vec<EncodedChunkRow>,
  #[icode(default)]
  pack_needle_bytes: Option<u64>,
  #[icode(default)]
  inline_data: Option<Vec<u8>>,
  #[icode(default)]
  chunk_tiers: Option<Vec<(u16, u32)>>,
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
  pub(crate) fn encode(&self) -> Vec<u8> {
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
    let view = EncodedObjEntryView {
      kind: self.kind as u8,
      data_cnt: self.loc.profile.data_cnt,
      parity_cnt: self.loc.profile.parity_cnt,
      stripe_byte: self.loc.profile.stripe_byte,
      pool_id: self.loc.pool_id.0,
      set_id: self.loc.set_id.0,
      orig_len: self.loc.orig_len,
      etag: self.loc.etag,
      checksum_alg: self.loc.checksum.alg.tag(),
      checksum_val: self.loc.checksum.value,
      epoch: self.loc.epoch.0,
      version: self.loc.version,
      flags,
      chunks: &chunks,
      pack_needle_bytes: self.pack_needle_bytes,
      inline_data: self.inline_data.as_deref(),
      chunk_tiers,
    };
    let payload = icode::encode(&view);
    let mut out = Vec::with_capacity(6 + 6 + payload.len() + 4);
    out.extend_from_slice(&OBJ_MAGIC);
    out.extend_from_slice(&OBJ_VERSION.to_le_bytes());
    out.push(self.alg_id);
    out.extend_from_slice(&self.incompat_flags.to_le_bytes());
    out.push(self.stripe_flags);
    out.extend_from_slice(&payload);
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, OBJ_MAGIC, OBJ_VERSION)?;
    if body.len() < 6 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: 6,
        actual: body.len() as u32,
      }));
    }
    let hdr_alg = body[0];
    let hdr_incompat = u32::from_le_bytes([body[1], body[2], body[3], body[4]]);
    let hdr_stripe_flags = body[5];
    if hdr_incompat != 0
      || hdr_alg != POOL_ALG_EC_SIMD
      || (hdr_stripe_flags & !KNOWN_STRIPE_FLAGS) != 0
    {
      return Err(PoolErr::Obj(ObjErr::Protocol(
        format!(
          "unsupported pool entry alg_id={hdr_alg} incompat_flags={hdr_incompat:#x} stripe_flags={hdr_stripe_flags:#x}"
        )
        .into(),
      )));
    }
    let wire: EncodedObjEntry = icode::decode(&body[6..]).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(OBJ_VERSION),
        actual: 0,
      })
    })?;
    if let Some(ref tiers) = wire.chunk_tiers
      && tiers.len() != wire.chunks.len()
    {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: wire.chunks.len() as u32,
        actual: tiers.len() as u32,
      }));
    }
    if (wire.flags & !OBJ_FLAG_MASK) != 0 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(wire.flags),
      }));
    }
    let kind = EntryKind::from_tag(wire.kind)?;
    let alg = ChecksumAlg::from_tag(wire.checksum_alg)?;
    let codec = CodecKind::from_tag(wire.flags & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(wire.flags),
    }))?;
    let stream_class =
      StreamClass::from_tag((wire.flags >> 2) & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: u32::from(wire.flags),
      }))?;
    let high_entropy_hint = (wire.flags & 0x10) != 0;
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

    Ok(Self {
      kind,
      loc: ObjLocator {
        pool_id: PoolId(wire.pool_id),
        set_id: SetId(wire.set_id),
        profile: EcProfile {
          data_cnt: wire.data_cnt,
          parity_cnt: wire.parity_cnt,
          stripe_byte: wire.stripe_byte,
        },
        orig_len: wire.orig_len,
        etag: wire.etag,
        checksum: Checksum::new(alg, wire.checksum_val),
        epoch: Epoch(wire.epoch),
        version: wire.version,
        codec,
        high_entropy_hint,
        stream_class,
      },
      chunks,
      pack_needle_bytes: wire.pack_needle_bytes,
      alg_id: hdr_alg,
      incompat_flags: hdr_incompat,
      stripe_flags: hdr_stripe_flags,
      inline_data: wire.inline_data,
    })
  }
}

/// Authoritative persisted storage telemetry checkpoint and monotonic version watermark.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
pub(crate) struct PersistedAuxStats {
  pub(crate) live_obj_cnt: u64,
  pub(crate) logical_bytes: u64,
  pub(crate) stored_bytes: u64,
  pub(crate) physical_shard_bytes: u64,
  pub(crate) pack_total_bytes: u64,
  pub(crate) pack_raw_needle_bytes: u64,
  pub(crate) pack_dead_reported_bytes: u64,
  pub(crate) dedup_logical_bytes: u64,
  pub(crate) dedup_unique_bytes: u64,
  pub(crate) max_ver_watermark: u64,
}

impl PersistedAuxStats {
  pub(crate) fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(&STATS_MAGIC);
    out.extend_from_slice(&STATS_VERSION.to_le_bytes());
    out.extend_from_slice(&icode::encode(self));
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, STATS_MAGIC, STATS_VERSION)?;
    icode::decode(body).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      })
    })
  }
}
