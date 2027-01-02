//! Persistent CRC32C-framed topology and chunked object locator/tombstone codecs.

use anydb_spi_obj::{ObjErr, ObjKey};
use anydb_spi_type::{PoolId, SetId};
use byte_b64::B64_ORD;
use crc32c_simd::{TAG_TRAILER_LEN, crc32c, seal_tagged_frame, verify_tagged_frame};
use ec_stripe::EcProfile;
use icode::{Decode, Encode};
use ihash::hash128;

use crate::{
  error::{PoolErr, PoolResult},
  gc::GcIntentReq,
  types::{ObjLocator, POOL_ALG_EC_SIMD, PoolState},
};

mod obj;

pub(crate) use self::obj::{EntryKind, OBJ_HEAD_LEN, PersistedObjEntry, PersistedObjEntryHead};

const TOPO_MAGIC: [u8; 4] = *b"PTOP";
const TOPO_VERSION: u16 = 4;
const STATS_MAGIC: [u8; 4] = *b"PSTA";
const STATS_VERSION: u16 = 2;
const HANDOFF_MAGIC: [u8; 4] = *b"PGCH";
const HANDOFF_VERSION: u16 = 1;
const CLUSTER_ID_MAGIC: [u8; 4] = *b"PCID";
const CLUSTER_ID_VERSION: u16 = 1;

const HEAD_KEY: &str = "sys/pool/topo/head";
const CLUSTER_ID_KEY: &str = "sys/pool/cluster_id";
const STATS_AUX_KEY: &str = "sys/pool/stats/aux";
pub(crate) const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
pub(crate) const OBJ_POOL_IDX_PREFIX: &str = "sys/pool/idx/";
pub(crate) const OBJ_GC_HANDOFF_PREFIX: &str = "sys/pool/handoff/";
const COMPACT_SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

/// Appends an order-preserving, prefix-free compact ASCII integer into `out`.
///
/// Values `0..37` take 1 byte in `[-0-9A-Z]`; larger values emit a length tag
/// in `'a'..='k'` (`1..=11` digits) followed by big-endian base-64 digits from
/// [`B64_ORD`], preserving unsigned numeric order and `ObjKey` validity.
fn push_compact_u64(out: &mut String, mut v: u64) {
  if v < COMPACT_SMALL.len() as u64 {
    out.push(char::from(COMPACT_SMALL[v as usize]));
    return;
  }
  let mut buf = [0_u8; 11];
  let mut len = 0_usize;
  while v > 0 {
    buf[len] = B64_ORD[(v & 63) as usize];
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

pub(crate) fn cluster_id_key() -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(CLUSTER_ID_KEY)?)
}

pub(crate) fn gen_nonzero_cluster_uuid() -> PoolResult<[u8; 16]> {
  let mut id = [0_u8; 16];
  getrandom::fill(&mut id)
    .map_err(|err| PoolErr::Obj(ObjErr::Backend(format!("csprng failed: {err}").into())))?;
  if id == [0; 16] {
    id[0] = 1;
  }
  Ok(id)
}

pub(crate) fn encode_cluster_id(id: [u8; 16]) -> Vec<u8> {
  let mut out = Vec::with_capacity(6 + 16 + 4);
  out.extend_from_slice(&CLUSTER_ID_MAGIC);
  out.extend_from_slice(&CLUSTER_ID_VERSION.to_le_bytes());
  out.extend_from_slice(&id);
  finish_frame(out)
}

pub(crate) fn decode_cluster_id(raw: &[u8]) -> PoolResult<[u8; 16]> {
  let body = verify_frame(raw, CLUSTER_ID_MAGIC, CLUSTER_ID_VERSION)?;
  let id: [u8; 16] = body.try_into().map_err(|_| {
    PoolErr::Obj(ObjErr::Corrupt {
      expected: 16,
      actual: body.len().min(u32::MAX as usize) as u32,
    })
  })?;
  if id == [0; 16] {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: 1,
      actual: 0,
    }));
  }
  Ok(id)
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

#[must_use]
pub(crate) fn obj_pool_idx_prefix(pool_id: PoolId) -> String {
  format!("{OBJ_POOL_IDX_PREFIX}{:08x}/", pool_id.0)
}

pub(crate) fn obj_pool_idx_key(pool_id: PoolId, key: &ObjKey) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!(
    "{OBJ_POOL_IDX_PREFIX}{:08x}/{}",
    pool_id.0,
    key.as_str()
  ))?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolIdxVal {
  pub(crate) set_id: u32,
  pub(crate) version: u64,
  pub(crate) orig_len: u64,
}

#[must_use]
pub(crate) fn encode_pool_idx_val(val: PoolIdxVal) -> [u8; 20] {
  let mut out = [0_u8; 20];
  out[..4].copy_from_slice(&val.set_id.to_le_bytes());
  out[4..12].copy_from_slice(&val.version.to_le_bytes());
  out[12..20].copy_from_slice(&val.orig_len.to_le_bytes());
  out
}

pub(crate) fn obj_gc_handoff_prefix(key: &ObjKey) -> String {
  let key_hash = hash128(key.as_str().as_bytes());
  format!("{OBJ_GC_HANDOFF_PREFIX}{key_hash:032x}/")
}

pub(crate) fn obj_gc_handoff_key(key: &ObjKey, version: u64) -> PoolResult<ObjKey> {
  let prefix = obj_gc_handoff_prefix(key);
  Ok(ObjKey::parse(&format!("{prefix}{version:016x}"))?)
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
  let body_len = body.len();
  body.resize(body_len + TAG_TRAILER_LEN, 0);
  let sealed = seal_tagged_frame(&mut body);
  debug_assert!(sealed);
  body
}

pub(crate) fn verify_frame(raw: &[u8], magic: [u8; 4], version: u16) -> PoolResult<&[u8]> {
  if raw.len() < 10 {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: 10,
      actual: raw.len() as u32,
    }));
  }
  let Some(body) = verify_tagged_frame(raw) else {
    let body_end = raw.len() - TAG_TRAILER_LEN;
    let want = u32::from_le_bytes([
      raw[body_end],
      raw[body_end + 1],
      raw[body_end + 2],
      raw[body_end + 3],
    ]);
    let actual = crc32c(&raw[..body_end]);
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: want,
      actual,
    }));
  };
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

/// Durable physical locator persisted alongside a drive endpoint in `PTOP`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Encode, Decode)]
pub struct DriveLocator {
  /// Persistent 16-byte volume UUID identifying the physical drive.
  pub vol_uuid: [u8; 16],
  /// Logical node identifier owning this drive (empty when unspecified).
  pub node_id: Box<str>,
  /// Local directory path on the owning node (empty when remote or unset).
  pub local_path: Box<str>,
  /// Remote peer object RPC socket address (empty when local-only or unset).
  pub remote_addr: Box<str>,
}

/// Read-only view of a persisted drive endpoint passed to topology resolvers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoDriveDesc {
  /// Stable drive endpoint identifier.
  pub endpoint: Box<str>,
  /// Persisted online flag for this drive.
  pub online: bool,
  /// Persisted physical drive locator metadata.
  pub locator: DriveLocator,
}

/// Read-only view of a persisted erasure set passed to topology resolvers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoSetDesc {
  /// Erasure set identifier within its owning pool.
  pub set_id: SetId,
  /// Ordered drive descriptors matching shard positions `0..data_cnt + parity_cnt`.
  pub drives: Vec<TopoDriveDesc>,
}

/// Read-only view of a persisted pool passed to topology resolvers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoPoolDesc {
  /// Unique pool identifier.
  pub pool_id: PoolId,
  /// Erasure coding profile locked for the lifetime of this pool.
  pub profile: EcProfile,
  /// Persisted relative write weight.
  pub weight: u32,
  /// Persisted lifecycle state.
  pub state: PoolState,
  /// Persisted storage tier label.
  pub tier: Box<str>,
  /// Erasure sets belonging to this pool.
  pub sets: Vec<TopoSetDesc>,
}

impl TopoPoolDesc {
  pub(crate) fn from_meta(pmeta: &PersistedPoolMeta) -> Self {
    let sets = pmeta
      .sets
      .iter()
      .map(|s| {
        let drives = s
          .endpoints
          .iter()
          .enumerate()
          .map(|(idx, ep)| TopoDriveDesc {
            endpoint: ep.clone(),
            online: s.online_li.get(idx).copied().unwrap_or(true),
            locator: s.locators.get(idx).cloned().unwrap_or_default(),
          })
          .collect();
        TopoSetDesc {
          set_id: s.set_id,
          drives,
        }
      })
      .collect();
    Self {
      pool_id: pmeta.pool_id,
      profile: pmeta.profile,
      weight: pmeta.weight,
      state: pmeta.state,
      tier: pmeta.tier.clone(),
      sets,
    }
  }
}

#[derive(Encode)]
struct EncodedDriveLocatorView<'a> {
  vol_uuid: [u8; 16],
  node_id: &'a str,
  local_path: &'a str,
  remote_addr: &'a str,
}

#[derive(Decode)]
struct EncodedDriveLocator {
  vol_uuid: [u8; 16],
  node_id: Box<str>,
  local_path: Box<str>,
  remote_addr: Box<str>,
}

#[derive(Encode)]
struct EncodedSetMetaView<'a> {
  set_id: u32,
  endpoints: &'a [Box<str>],
  online_li: &'a [bool],
  locators: Vec<EncodedDriveLocatorView<'a>>,
}

#[derive(Decode)]
struct EncodedSetMeta {
  set_id: u32,
  endpoints: Vec<Box<str>>,
  online_li: Vec<bool>,
  locators: Vec<EncodedDriveLocator>,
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
  /// Per-endpoint online flags aligned with `endpoints`.
  pub(crate) online_li: Vec<bool>,
  /// Per-endpoint durable physical locators aligned with `endpoints`.
  pub(crate) locators: Vec<DriveLocator>,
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
            online_li: &s.online_li,
            locators: s
              .locators
              .iter()
              .map(|loc| EncodedDriveLocatorView {
                vol_uuid: loc.vol_uuid,
                node_id: loc.node_id.as_ref(),
                local_path: loc.local_path.as_ref(),
                remote_addr: loc.remote_addr.as_ref(),
              })
              .collect(),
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
        .map(|s| {
          if s.online_li.len() != s.endpoints.len() {
            return Err(PoolErr::Obj(ObjErr::Corrupt {
              expected: s.endpoints.len() as u32,
              actual: s.online_li.len() as u32,
            }));
          }
          if s.locators.len() != s.endpoints.len() {
            return Err(PoolErr::Obj(ObjErr::Corrupt {
              expected: s.endpoints.len() as u32,
              actual: s.locators.len() as u32,
            }));
          }
          Ok(PersistedSetMeta {
            set_id: SetId(s.set_id),
            endpoints: s.endpoints,
            online_li: s.online_li,
            locators: s
              .locators
              .into_iter()
              .map(|loc| DriveLocator {
                vol_uuid: loc.vol_uuid,
                node_id: loc.node_id,
                local_path: loc.local_path,
                remote_addr: loc.remote_addr,
              })
              .collect(),
          })
        })
        .collect::<PoolResult<Vec<_>>>()?;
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

/// Classification of a durable GC handoff pending promotion into `sys/pool/gc/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
#[repr(u8)]
pub(crate) enum GcHandoffKind {
  /// Previously committed version superseded by an overwrite or delete.
  Obsolete = 1,
  /// Unpublished shards left by an aborted write or lost CAS race.
  Unpublished = 2,
  /// Unpublished shards whose write quorum abandoned pending shard futures.
  UnpublishedInflight = 3,
}

impl GcHandoffKind {
  #[inline]
  pub(crate) const fn defer_grace(self) -> bool {
    matches!(self, Self::Obsolete)
  }

  #[inline]
  pub(crate) const fn unpublished(abandoned_inflight: bool) -> Self {
    if abandoned_inflight {
      Self::UnpublishedInflight
    } else {
      Self::Unpublished
    }
  }
}

/// Replayable persistent GC handoff stored under `sys/pool/handoff/` before/across catalog edits.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub(crate) struct PersistedGcHandoff {
  pub(crate) kind: GcHandoffKind,
  pub(crate) pool_id: u32,
  pub(crate) set_id: u32,
  pub(crate) version: u64,
  pub(crate) chunk_cnt: u32,
  pub(crate) key: String,
}

impl PersistedGcHandoff {
  pub(crate) fn from_loc(
    kind: GcHandoffKind,
    loc: ObjLocator,
    chunk_cnt: u32,
    key: &ObjKey,
  ) -> Self {
    Self {
      kind,
      pool_id: loc.pool_id.0,
      set_id: loc.set_id.0,
      version: loc.version,
      chunk_cnt,
      key: key.as_str().to_owned(),
    }
  }

  pub(crate) fn as_gc_req<'a>(&self, key: &'a ObjKey) -> GcIntentReq<'a> {
    GcIntentReq {
      pool_id: PoolId(self.pool_id),
      set_id: SetId(self.set_id),
      version: self.version,
      chunk_cnt: self.chunk_cnt,
      key,
      kind: self.kind,
    }
  }

  pub(crate) fn encode(&self) -> Vec<u8> {
    let payload = icode::encode(self);
    let mut out = Vec::with_capacity(6 + payload.len() + 4);
    out.extend_from_slice(&HANDOFF_MAGIC);
    out.extend_from_slice(&HANDOFF_VERSION.to_le_bytes());
    out.extend_from_slice(&payload);
    finish_frame(out)
  }

  pub(crate) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, HANDOFF_MAGIC, HANDOFF_VERSION)?;
    icode::decode(body).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(HANDOFF_VERSION),
        actual: 0,
      })
    })
  }
}
