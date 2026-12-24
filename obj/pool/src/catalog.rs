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

struct Reader<'a> {
  buf: &'a [u8],
  off: usize,
}

impl<'a> Reader<'a> {
  fn take(&mut self, n: usize) -> PoolResult<&'a [u8]> {
    let end = self.off.checked_add(n).ok_or(PoolErr::Obj(ObjErr::Corrupt {
      expected: n as u32,
      actual: 0,
    }))?;
    if end > self.buf.len() {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: end as u32,
        actual: self.buf.len() as u32,
      }));
    }
    let slice = &self.buf[self.off..end];
    self.off = end;
    Ok(slice)
  }

  fn u8(&mut self) -> PoolResult<u8> {
    Ok(self.take(1)?[0])
  }

  fn u16(&mut self) -> PoolResult<u16> {
    let b = self.take(2)?;
    Ok(u16::from_le_bytes([b[0], b[1]]))
  }

  fn u32(&mut self) -> PoolResult<u32> {
    let b = self.take(4)?;
    Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
  }

  fn u64(&mut self) -> PoolResult<u64> {
    let b = self.take(8)?;
    Ok(u64::from_le_bytes([
      b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
    ]))
  }

  fn str_box(&mut self) -> PoolResult<Box<str>> {
    let len = self.u32()? as usize;
    let bytes = self.take(len)?;
    let s = str::from_utf8(bytes).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: len as u32,
        actual: 0,
      })
    })?;
    Ok(s.into())
  }
}

fn push_str(out: &mut Vec<u8>, s: &str) {
  out.extend_from_slice(&(s.len() as u32).to_le_bytes());
  out.extend_from_slice(s.as_bytes());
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
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&TOPO_MAGIC);
    out.extend_from_slice(&TOPO_VERSION.to_le_bytes());
    out.extend_from_slice(&self.cluster_gen.to_le_bytes());
    out.extend_from_slice(&self.max_ec_width.to_le_bytes());
    out.extend_from_slice(&(self.pools.len() as u32).to_le_bytes());
    for p in &self.pools {
      out.extend_from_slice(&p.pool_id.0.to_le_bytes());
      out.push(p.profile.data_cnt);
      out.push(p.profile.parity_cnt);
      out.extend_from_slice(&p.profile.stripe_byte.to_le_bytes());
      out.extend_from_slice(&p.weight.to_le_bytes());
      out.push(p.state.tag());
      push_str(&mut out, &p.tier);
      out.extend_from_slice(&(p.sets.len() as u32).to_le_bytes());
      for s in &p.sets {
        out.extend_from_slice(&s.set_id.0.to_le_bytes());
        out.extend_from_slice(&(s.endpoints.len() as u32).to_le_bytes());
        for ep in &s.endpoints {
          push_str(&mut out, ep);
        }
      }
    }
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, TOPO_MAGIC, TOPO_VERSION)?;
    let mut r = Reader { buf: body, off: 0 };
    let cluster_gen = r.u64()?;
    let max_ec_width = r.u16()?;
    let pool_cnt = r.u32()? as usize;
    let mut pools = Vec::with_capacity(pool_cnt.min(256));
    for _ in 0..pool_cnt {
      let pool_id = PoolId(r.u32()?);
      let data_cnt = r.u8()?;
      let parity_cnt = r.u8()?;
      let stripe_byte = r.u32()?;
      let weight = r.u32()?;
      let state = PoolState::from_tag(r.u8()?)?;
      let tier = r.str_box()?;
      let set_cnt = r.u32()? as usize;
      let mut sets = Vec::with_capacity(set_cnt.min(256));
      for _ in 0..set_cnt {
        let set_id = SetId(r.u32()?);
        let ep_cnt = r.u32()? as usize;
        let mut endpoints = Vec::with_capacity(ep_cnt.min(256));
        for _ in 0..ep_cnt {
          endpoints.push(r.str_box()?);
        }
        sets.push(PersistedSetMeta { set_id, endpoints });
      }
      pools.push(PersistedPoolMeta {
        pool_id,
        profile: EcProfile {
          data_cnt,
          parity_cnt,
          stripe_byte,
        },
        weight,
        state,
        tier,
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

/// Persisted object locator + per-chunk pipeline metadata committed at a specific version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PersistedObjEntry {
  pub(crate) kind: EntryKind,
  pub(crate) loc: ObjLocator,
  pub(crate) chunks: Vec<ChunkMeta>,
}

impl PersistedObjEntry {
  pub(crate) fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(&OBJ_MAGIC);
    out.extend_from_slice(&OBJ_VERSION_V2.to_le_bytes());
    out.push(self.kind as u8);
    out.push(self.loc.profile.data_cnt);
    out.push(self.loc.profile.parity_cnt);
    out.extend_from_slice(&self.loc.profile.stripe_byte.to_le_bytes());
    out.extend_from_slice(&self.loc.pool_id.0.to_le_bytes());
    out.extend_from_slice(&self.loc.set_id.0.to_le_bytes());
    out.extend_from_slice(&self.loc.orig_len.to_le_bytes());
    out.extend_from_slice(&self.loc.etag.to_le_bytes());
    out.push(self.loc.checksum.alg.tag());
    out.extend_from_slice(&self.loc.checksum.value.to_le_bytes());
    out.extend_from_slice(&self.loc.epoch.0.to_le_bytes());
    out.extend_from_slice(&self.loc.version.to_le_bytes());
    let flags = (self.loc.codec.tag() & 0x03)
      | ((self.loc.stream_class.tag() & 0x03) << 2)
      | (u8::from(self.loc.high_entropy_hint) << 4);
    out.push(flags);

    let rows: Vec<EncodedChunkRow> = self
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
      .collect();
    let chunk_bytes = icode::encode(&rows);
    out.extend_from_slice(&(chunk_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&chunk_bytes);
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
    let mut r = Reader { buf: body, off: 0 };
    let kind = EntryKind::from_tag(r.u8()?)?;
    let data_cnt = r.u8()?;
    let parity_cnt = r.u8()?;
    let stripe_byte = r.u32()?;
    let pool_id = PoolId(r.u32()?);
    let set_id = SetId(r.u32()?);
    let orig_len = r.u64()?;
    let etag = r.u64()?;
    let alg = ChecksumAlg::from_tag(r.u8()?)?;
    let checksum_val = r.u32()?;
    let epoch = Epoch(r.u64()?);
    let version = r.u64()?;
    let flags = r.u8()?;
    let codec = CodecKind::from_tag(flags & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
      expected: 0,
      actual: u32::from(flags),
    }))?;
    let stream_class =
      StreamClass::from_tag((flags >> 2) & 0x03).ok_or(PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: u32::from(flags),
      }))?;
    let high_entropy_hint = (flags & 0x10) != 0;

    let chunks = if ver == OBJ_VERSION_V1 {
      Vec::new()
    } else {
      let clen = r.u32()? as usize;
      let cbytes = r.take(clen)?;
      let rows: Vec<EncodedChunkRow> =
        icode::decode(cbytes).map_err(|_| PoolErr::Obj(ObjErr::Corrupt { expected: 2, actual: 0 }))?;
      let mut out = Vec::with_capacity(rows.len());
      for row in rows {
        let chunk_codec = CodecKind::from_tag(row.codec).ok_or(PoolErr::Obj(ObjErr::Corrupt {
          expected: 0,
          actual: u32::from(row.codec),
        }))?;
        out.push(ChunkMeta {
          raw_len: row.raw_len,
          stored_len: row.stored_len,
          stored_crc32c: row.stored_crc32c,
          codec: chunk_codec,
          high_entropy_hint: row.high_entropy_hint,
          tier_id: row.tier_id,
          dict_id: row.dict_id,
        });
      }
      out
    };

    Ok(Self {
      kind,
      loc: ObjLocator {
        pool_id,
        set_id,
        profile: EcProfile {
          data_cnt,
          parity_cnt,
          stripe_byte,
        },
        orig_len,
        etag,
        checksum: Checksum::new(alg, checksum_val),
        epoch,
        version,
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
  out.extend_from_slice(&epoch.0.to_le_bytes());
  finish_frame(out)
}

/// Decodes and CRC32C-verifies a persisted epoch fence marker.
pub(crate) fn decode_fence(raw: &[u8]) -> PoolResult<Epoch> {
  let body = verify_frame(raw, FENCE_MAGIC, FENCE_VERSION)?;
  let mut r = Reader { buf: body, off: 0 };
  Ok(Epoch(r.u64()?))
}
