//! Persistent CRC32C-framed topology, chunked v2/v1 object locator, tombstone, and fence codecs.

use anydb_obj_ec::EcProfile;
use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, StreamClass};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use icode::{Decode, Encode};

use crate::{
  error::{PoolErr, PoolResult},
  types::{ChunkMeta, ObjLocator, PoolState},
};

const TOPO_MAGIC: [u8; 4] = *b"PTOP";
const TOPO_VERSION: u16 = 1;
const OBJ_MAGIC: [u8; 4] = *b"POBJ";
const OBJ_VERSION_V1: u16 = 1;
const OBJ_VERSION_V2: u16 = 2;
const FENCE_MAGIC: [u8; 4] = *b"PFEN";
const FENCE_VERSION: u16 = 1;

const HEAD_KEY: &str = "sys/pool/topo/head";
pub(crate) const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";

pub(crate) fn topo_head_key() -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(HEAD_KEY)?)
}

pub(crate) fn topo_gen_key(cluster_gen: u64) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!("sys/pool/topo/g/{cluster_gen:016x}"))?)
}

pub(crate) fn obj_entry_key(key: &ObjKey) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!("{OBJ_ENTRY_PREFIX}{}", key.as_str()))?)
}

pub(crate) fn fence_key(scope: &str) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!("sys/pool/fence/{scope}"))?)
}

pub(crate) fn make_shard_key(
  pool_id: PoolId,
  set_id: SetId,
  version: u64,
  key: &ObjKey,
  shard_idx: usize,
) -> PoolResult<ObjKey> {
  let raw = format!(
    "p/{}/s/{}/v/{version:016x}/o/{}/d/{shard_idx}",
    pool_id.0,
    set_id.0,
    key.as_str()
  );
  Ok(ObjKey::parse(&raw)?)
}

pub(crate) fn make_chunk_shard_key(
  pool_id: PoolId,
  set_id: SetId,
  version: u64,
  chunk_idx: usize,
  key: &ObjKey,
  shard_idx: usize,
) -> PoolResult<ObjKey> {
  if chunk_idx == 0 {
    return make_shard_key(pool_id, set_id, version, key, shard_idx);
  }
  let raw = format!(
    "p/{}/s/{}/v/{version:016x}/c/{chunk_idx}/o/{}/d/{shard_idx}",
    pool_id.0,
    set_id.0,
    key.as_str()
  );
  Ok(ObjKey::parse(&raw)?)
}

fn finish_frame(mut body: Vec<u8>) -> Vec<u8> {
  let crc = crc32c(&body);
  body.extend_from_slice(&crc.to_le_bytes());
  body
}

fn verify_frame_any_version(raw: &[u8], magic: [u8; 4]) -> PoolResult<(u16, &[u8])> {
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
  Ok((ver, &body[6..]))
}

fn verify_frame(raw: &[u8], magic: [u8; 4], version: u16) -> PoolResult<&[u8]> {
  let (ver, body) = verify_frame_any_version(raw, magic)?;
  if ver != version {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: u32::from(version),
      actual: u32::from(ver),
    }));
  }
  Ok(body)
}

#[derive(Encode, Decode)]
struct EncodedSetMeta {
  set_id: u32,
  endpoints: Vec<String>,
}

#[derive(Encode, Decode)]
struct EncodedPoolMeta {
  pool_id: u32,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  weight: u32,
  state: u8,
  tier: String,
  sets: Vec<EncodedSetMeta>,
}

#[derive(Encode, Decode)]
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
    let wire = EncodedTopo {
      cluster_gen: self.cluster_gen,
      max_ec_width: self.max_ec_width,
      pools: self
        .pools
        .iter()
        .map(|p| EncodedPoolMeta {
          pool_id: p.pool_id.0,
          data_cnt: p.profile.data_cnt,
          parity_cnt: p.profile.parity_cnt,
          stripe_byte: p.profile.stripe_byte,
          weight: p.weight,
          state: p.state.tag(),
          tier: p.tier.to_string(),
          sets: p
            .sets
            .iter()
            .map(|s| EncodedSetMeta {
              set_id: s.set_id.0,
              endpoints: s.endpoints.iter().map(ToString::to_string).collect(),
            })
            .collect(),
        })
        .collect(),
    };
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&TOPO_MAGIC);
    out.extend_from_slice(&TOPO_VERSION.to_le_bytes());
    out.extend_from_slice(&icode::encode(&wire));
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, TOPO_MAGIC, TOPO_VERSION)?;
    let wire: EncodedTopo =
      icode::decode(body).map_err(|_| PoolErr::Obj(ObjErr::Corrupt { expected: 1, actual: 0 }))?;
    let mut pools = Vec::with_capacity(wire.pools.len());
    for p in wire.pools {
      let state = PoolState::from_tag(p.state)?;
      let sets = p
        .sets
        .into_iter()
        .map(|s| PersistedSetMeta {
          set_id: SetId(s.set_id),
          endpoints: s.endpoints.into_iter().map(String::into_boxed_str).collect(),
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
        tier: p.tier.into_boxed_str(),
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
  codec: u8,
  high_entropy_hint: bool,
  tier_id: u16,
  dict_id: u32,
}

#[derive(Encode, Decode)]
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
}

/// Persisted object locator + per-chunk pipeline metadata committed at a specific version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedObjEntry {
  pub(crate) kind: EntryKind,
  pub(crate) loc: ObjLocator,
  pub(crate) chunks: Vec<ChunkMeta>,
}

impl PersistedObjEntry {
  pub(crate) fn encode(&self) -> Vec<u8> {
    let flags = (self.loc.codec.tag() & 0x03)
      | ((self.loc.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.loc.high_entropy_hint) << 4);
    let wire = EncodedObjEntry {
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
      chunks: self
        .chunks
        .iter()
        .map(|c| EncodedChunkRow {
          raw_len: c.raw_len,
          stored_len: c.stored_len,
          stored_crc32c: c.stored_crc32c,
          codec: c.codec.tag(),
          high_entropy_hint: c.high_entropy_hint,
          tier_id: c.tier_id,
          dict_id: c.dict_id,
        })
        .collect(),
    };
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(&OBJ_MAGIC);
    out.extend_from_slice(&OBJ_VERSION_V2.to_le_bytes());
    out.extend_from_slice(&icode::encode(&wire));
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let (ver, body) = verify_frame_any_version(raw, OBJ_MAGIC)?;
    if ver != OBJ_VERSION_V1 && ver != OBJ_VERSION_V2 {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(OBJ_VERSION_V2),
        actual: u32::from(ver),
      }));
    }
    let wire: EncodedObjEntry =
      icode::decode(body).map_err(|_| PoolErr::Obj(ObjErr::Corrupt { expected: 2, actual: 0 }))?;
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
    if ver == OBJ_VERSION_V2 {
      for row in wire.chunks {
        let chunk_codec = CodecKind::from_tag(row.codec).ok_or(PoolErr::Obj(ObjErr::Corrupt {
          expected: 0,
          actual: u32::from(row.codec),
        }))?;
        chunks.push(ChunkMeta {
          raw_len: row.raw_len,
          stored_len: row.stored_len,
          stored_crc32c: row.stored_crc32c,
          codec: chunk_codec,
          high_entropy_hint: row.high_entropy_hint,
          tier_id: row.tier_id,
          dict_id: row.dict_id,
        });
      }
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
    })
  }
}

/// Encodes a persisted epoch fence marker.
pub(crate) fn encode_fence(epoch: Epoch) -> Vec<u8> {
  let mut out = Vec::with_capacity(18);
  out.extend_from_slice(&FENCE_MAGIC);
  out.extend_from_slice(&FENCE_VERSION.to_le_bytes());
  out.extend_from_slice(&icode::encode(&epoch.0));
  finish_frame(out)
}

/// Decodes and CRC32C-verifies a persisted epoch fence marker.
pub(crate) fn decode_fence(raw: &[u8]) -> PoolResult<Epoch> {
  let body = verify_frame(raw, FENCE_MAGIC, FENCE_VERSION)?;
  let epoch: u64 =
    icode::decode(body).map_err(|_| PoolErr::Obj(ObjErr::Corrupt { expected: 8, actual: 0 }))?;
  Ok(Epoch(epoch))
}
