//! `PEVO` v1 ownership stamp codec for offline replica replacement.

use anydb_spi_obj::ObjKey;
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use ihash::hash128;

use super::super::EcPoolLayout;
use crate::error::{Error, Result};

pub(super) const VOL_OWNER_KEY: &str = "sys/node/vol_owner";
const VOL_OWNER_MAGIC: [u8; 4] = *b"PEVO";
const VOL_OWNER_VERSION: u8 = 1;
const VOL_OWNER_LEN: usize = 56;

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

pub(super) fn parse_key(raw: &str) -> Result<ObjKey> {
  ObjKey::parse(raw).map_err(|err| Error::Server(format!("invalid object key `{raw}`: {err}")))
}
