//! Persistent CRC32C-framed topology and chunked v2/v1 object locator/tombstone codecs.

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
const TOPO_VERSION_V1: u16 = 1;
const TOPO_VERSION: u16 = 2;
const OBJ_MAGIC: [u8; 4] = *b"POBJ";
const OBJ_VERSION_V1: u16 = 1;
const OBJ_VERSION_V2: u16 = 2;
const OBJ_VERSION_V3: u16 = 3;
const OBJ_VERSION_V4: u16 = 4;
const STATS_MAGIC: [u8; 4] = *b"PSTA";
const STATS_VERSION: u16 = 1;
const KNOWN_STRIPE_FLAGS: u8 = 0;

const HEAD_KEY: &str = "sys/pool/topo/head";
const STATS_AUX_KEY: &str = "sys/pool/stats/aux";
pub(crate) const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";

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

#[derive(Encode, Decode)]
struct EncodedPoolMetaV2 {
  base: EncodedPoolMeta,
  alg_id: u8,
  incompat_flags: u32,
}

#[derive(Encode, Decode)]
struct EncodedTopoV2 {
  cluster_gen: u64,
  max_ec_width: u16,
  pools: Vec<EncodedPoolMetaV2>,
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
    let wire = EncodedTopoV2 {
      cluster_gen: self.cluster_gen,
      max_ec_width: self.max_ec_width,
      pools: self
        .pools
        .iter()
        .map(|p| EncodedPoolMetaV2 {
          base: EncodedPoolMeta {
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
          },
          alg_id: p.alg_id,
          incompat_flags: p.incompat_flags,
        })
        .collect(),
    };
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&TOPO_MAGIC);
    out.extend_from_slice(&TOPO_VERSION.to_le_bytes());
    out.push(hdr_alg_id);
    out.extend_from_slice(&hdr_incompat.to_le_bytes());
    out.extend_from_slice(&icode::encode(&wire));
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let (ver, body) = verify_frame_any_version(raw, TOPO_MAGIC)?;
    let (cluster_gen, max_ec_width, raw_pools): (u64, u16, Vec<EncodedPoolMetaV2>) =
      if ver == TOPO_VERSION {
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
            format!(
              "unsupported pool topo alg_id={hdr_alg} incompat_flags={hdr_incompat:#x}"
            )
            .into(),
          )));
        }
        let wire: EncodedTopoV2 = icode::decode(&body[5..]).map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: u32::from(TOPO_VERSION),
            actual: 0,
          })
        })?;
        (wire.cluster_gen, wire.max_ec_width, wire.pools)
      } else if ver == TOPO_VERSION_V1 {
        let wire: EncodedTopo = icode::decode(body).map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: u32::from(TOPO_VERSION_V1),
            actual: 0,
          })
        })?;
        let upgraded = wire
          .pools
          .into_iter()
          .map(|base| EncodedPoolMetaV2 {
            base,
            alg_id: POOL_ALG_EC_SIMD,
            incompat_flags: 0,
          })
          .collect();
        (wire.cluster_gen, wire.max_ec_width, upgraded)
      } else {
        return Err(PoolErr::Obj(ObjErr::Corrupt {
          expected: u32::from(TOPO_VERSION),
          actual: u32::from(ver),
        }));
      };
    let mut pools = Vec::with_capacity(raw_pools.len());
    for p2 in raw_pools {
      if p2.incompat_flags != 0 || p2.alg_id != POOL_ALG_EC_SIMD {
        return Err(PoolErr::Obj(ObjErr::Protocol(
          format!(
            "unsupported pool alg_id={} incompat_flags={:#x}",
            p2.alg_id, p2.incompat_flags
          )
          .into(),
        )));
      }
      let p = p2.base;
      let state = PoolState::from_tag(p.state)?;
      let sets = p
        .sets
        .into_iter()
        .map(|s| PersistedSetMeta {
          set_id: SetId(s.set_id),
          endpoints: s
            .endpoints
            .into_iter()
            .map(String::into_boxed_str)
            .collect(),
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
        alg_id: p2.alg_id,
        incompat_flags: p2.incompat_flags,
        sets,
      });
    }
    Ok(Self {
      cluster_gen,
      max_ec_width,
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

#[derive(Encode, Decode)]
struct EncodedObjEntryV3 {
  base: EncodedObjEntry,
  pack_needle_bytes: u64,
}

#[derive(Encode, Decode)]
struct EncodedObjEntryV4 {
  base: EncodedObjEntry,
  pack_needle_bytes: Option<u64>,
  alg_id: u8,
  incompat_flags: u32,
  stripe_flags: u8,
  inline_data: Option<Vec<u8>>,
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
  fn to_wire(&self) -> EncodedObjEntry {
    let flags = (self.loc.codec.tag() & 0x03)
      | ((self.loc.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.loc.high_entropy_hint) << 4);
    EncodedObjEntry {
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
    }
  }

  pub(crate) fn encode(&self) -> Vec<u8> {
    let wire = self.to_wire();
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(&OBJ_MAGIC);
    out.extend_from_slice(&OBJ_VERSION_V4.to_le_bytes());
    out.push(self.alg_id);
    out.extend_from_slice(&self.incompat_flags.to_le_bytes());
    out.push(self.stripe_flags);
    let v4 = EncodedObjEntryV4 {
      base: wire,
      pack_needle_bytes: self.pack_needle_bytes,
      alg_id: self.alg_id,
      incompat_flags: self.incompat_flags,
      stripe_flags: self.stripe_flags,
      inline_data: self.inline_data.clone(),
    };
    out.extend_from_slice(&icode::encode(&v4));
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let (ver, body) = verify_frame_any_version(raw, OBJ_MAGIC)?;
    if !(OBJ_VERSION_V1..=OBJ_VERSION_V4).contains(&ver) {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(OBJ_VERSION_V4),
        actual: u32::from(ver),
      }));
    }
    let (wire, pack_needle_bytes, alg_id, incompat_flags, stripe_flags, inline_data) =
      if ver == OBJ_VERSION_V4 {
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
        let v4: EncodedObjEntryV4 = icode::decode(&body[6..]).map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: 4,
            actual: 0,
          })
        })?;
        (
          v4.base,
          v4.pack_needle_bytes,
          v4.alg_id,
          v4.incompat_flags,
          v4.stripe_flags,
          v4.inline_data,
        )
      } else if ver == OBJ_VERSION_V3 {
        let v3: EncodedObjEntryV3 = icode::decode(body).map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: 3,
            actual: 0,
          })
        })?;
        (
          v3.base,
          Some(v3.pack_needle_bytes),
          POOL_ALG_EC_SIMD,
          0,
          0,
          None,
        )
      } else {
        let wire: EncodedObjEntry = icode::decode(body).map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: 2,
            actual: 0,
          })
        })?;
        (wire, None, POOL_ALG_EC_SIMD, 0, 0, None)
      };
    if incompat_flags != 0
      || alg_id != POOL_ALG_EC_SIMD
      || (stripe_flags & !KNOWN_STRIPE_FLAGS) != 0
    {
      return Err(PoolErr::Obj(ObjErr::Protocol(
        format!(
          "unsupported pool entry alg_id={alg_id} incompat_flags={incompat_flags:#x} stripe_flags={stripe_flags:#x}"
        )
        .into(),
      )));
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
    if ver >= OBJ_VERSION_V2 {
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
      pack_needle_bytes,
      alg_id,
      incompat_flags,
      stripe_flags,
      inline_data,
    })
  }
}

/// Persisted auxiliary telemetry deltas (`pack_dead_reported_bytes`, `dedup_*`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
pub(crate) struct PersistedAuxStats {
  pub(crate) pack_dead_reported_bytes: u64,
  pub(crate) dedup_logical_bytes: u64,
  pub(crate) dedup_unique_bytes: u64,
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
