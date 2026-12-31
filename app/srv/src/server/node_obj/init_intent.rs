//! Persistent verifiable first-time EC pool init intent codec and helpers (`FD1_10`).

use anydb_net::Shutdown;
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};
use ihash::{HashSet, HashSetExt, hash128};

use super::{EcPoolLayout, ec_pool::cold_start_backoff};
use crate::{
  error::{Error, Result},
  server::obj_adapter::NodePoolMetaStore,
};

pub(super) const POOL_INIT_INTENT_KEY: &str = "sys/node/pool_init";
pub(super) const MPOOL_INIT_INTENT_KEY: &str = "m/sys/node/pool_init";

const INIT_INTENT_MAGIC: [u8; 4] = *b"PEII";
const INIT_INTENT_VERSION: u8 = 1;
const INIT_INTENT_HDR_LEN: usize = 36;
const INIT_POOL_ID: u32 = 1;
const INIT_LAYOUT_GEN: u64 = 1;
const MAX_PERSIST_ATTEMPTS: usize = 12;

/// Validated first-time EC pool initialization intent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PoolInitIntent {
  pub(super) ec_k: u8,
  pub(super) ec_m: u8,
  pub(super) pool_id: u32,
  pub(super) layout_gen: u64,
  pub(super) cluster_id: [u8; 16],
  pub(super) slots: Vec<[u8; 16]>,
}

fn mismatch(why: &str) -> Error {
  Error::Invalid(format!("EC volume ownership mismatch: {why}"))
}

pub(super) fn layout_cluster_id(layout: &EcPoolLayout) -> [u8; 16] {
  hash128(&icode::encode(layout)).to_le_bytes()
}

fn validate_slots(slots: &[[u8; 16]], ec_k: u8, ec_m: u8) -> Result<()> {
  if ec_k == 0 || ec_m == 0 {
    return Err(mismatch("init intent requires a non-zero EC profile"));
  }
  if slots.is_empty() {
    return Err(mismatch("init intent has no slots"));
  }
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  if slots.len() < set_width || !slots.len().is_multiple_of(set_width) {
    return Err(mismatch("init intent slots do not form whole erasure sets"));
  }
  let mut seen = HashSet::with_capacity(slots.len());
  for &slot in slots {
    if slot == [0; 16] {
      return Err(mismatch("init intent contains zero slot uuid"));
    }
    if !seen.insert(slot) {
      return Err(mismatch("init intent contains duplicate slot uuid"));
    }
  }
  Ok(())
}

impl PoolInitIntent {
  pub(super) fn new(ec_k: u8, ec_m: u8, slots: Vec<[u8; 16]>) -> Result<Self> {
    validate_slots(&slots, ec_k, ec_m)?;
    let layout = EcPoolLayout {
      ec_k,
      ec_m,
      slots: slots.clone(),
    };
    Ok(Self {
      ec_k,
      ec_m,
      pool_id: INIT_POOL_ID,
      layout_gen: INIT_LAYOUT_GEN,
      cluster_id: layout_cluster_id(&layout),
      slots,
    })
  }

  pub(super) fn layout(&self) -> EcPoolLayout {
    EcPoolLayout {
      ec_k: self.ec_k,
      ec_m: self.ec_m,
      slots: self.slots.clone(),
    }
  }
}

pub(super) fn encode_pool_init_intent(intent: &PoolInitIntent) -> Vec<u8> {
  let payload = icode::encode(&intent.slots);
  let mut out = Vec::with_capacity(INIT_INTENT_HDR_LEN + payload.len() + TAG_TRAILER_LEN);
  out.extend_from_slice(&INIT_INTENT_MAGIC);
  out.extend_from_slice(&[INIT_INTENT_VERSION, intent.ec_k, intent.ec_m, 0]);
  out.extend_from_slice(&intent.pool_id.to_le_bytes());
  out.extend_from_slice(&intent.layout_gen.to_le_bytes());
  out.extend_from_slice(&intent.cluster_id);
  out.extend_from_slice(&payload);
  out.resize(out.len() + TAG_TRAILER_LEN, 0);
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  out
}

pub(super) fn decode_pool_init_intent(raw: &[u8]) -> Result<PoolInitIntent> {
  let bad = |why: &str| Error::Server(format!("corrupt {POOL_INIT_INTENT_KEY}: {why}"));
  if raw.len() < INIT_INTENT_HDR_LEN + TAG_TRAILER_LEN {
    return Err(bad("truncated init intent"));
  }
  if raw[..4] != INIT_INTENT_MAGIC {
    return Err(bad("invalid magic"));
  }
  if raw[4] != INIT_INTENT_VERSION || raw[7] != 0 {
    return Err(bad("unsupported version or flags"));
  }
  let Some(body) = verify_tagged_frame(raw) else {
    return Err(bad("crc32c mismatch"));
  };
  let pool_id = u32::from_le_bytes(body[8..12].try_into().map_err(|_| bad("pool_id"))?);
  let layout_gen = u64::from_le_bytes(body[12..20].try_into().map_err(|_| bad("layout_gen"))?);
  let cluster_id: [u8; 16] = body[20..36].try_into().map_err(|_| bad("cluster_id"))?;
  if pool_id != INIT_POOL_ID || layout_gen != INIT_LAYOUT_GEN {
    return Err(bad("unexpected pool_id or layout_gen"));
  }
  let ec_k = body[5];
  let ec_m = body[6];
  let payload = &body[INIT_INTENT_HDR_LEN..];
  let slots: Vec<[u8; 16]> =
    icode::decode(payload).map_err(|err| bad(&format!("icode decode failed: {err}")))?;
  if icode::encode(&slots).as_slice() != payload {
    return Err(bad("trailing bytes after slots"));
  }
  validate_slots(&slots, ec_k, ec_m).map_err(|err| bad(&err.to_string()))?;
  let layout = EcPoolLayout {
    ec_k,
    ec_m,
    slots: slots.clone(),
  };
  if layout_cluster_id(&layout) != cluster_id {
    return Err(bad("cluster_id does not match profile and slots"));
  }
  Ok(PoolInitIntent {
    ec_k,
    ec_m,
    pool_id,
    layout_gen,
    cluster_id,
    slots,
  })
}

pub(super) fn verify_layout_matches_intent(
  layout: &EcPoolLayout,
  intent: &PoolInitIntent,
) -> Result<()> {
  if layout.ec_k != intent.ec_k || layout.ec_m != intent.ec_m {
    return Err(mismatch("layout profile differs from init intent"));
  }
  if layout.slots != intent.slots {
    return Err(mismatch("layout slots differ from init intent"));
  }
  if layout_cluster_id(layout) != intent.cluster_id {
    return Err(mismatch("layout cluster_id differs from init intent"));
  }
  Ok(())
}

pub(super) fn verify_intent_slots_match_drives(
  intent: &PoolInitIntent,
  drive_uuid_li: &[[u8; 16]],
) -> Result<()> {
  if intent.slots.len() != drive_uuid_li.len() {
    return Err(mismatch(
      "init intent slot count differs from mounted drives",
    ));
  }
  let mut seen = HashSet::with_capacity(drive_uuid_li.len());
  for uuid in drive_uuid_li {
    if *uuid == [0; 16] || !intent.slots.contains(uuid) {
      return Err(mismatch("init intent slot membership changed"));
    }
    if !seen.insert(*uuid) {
      return Err(mismatch("mounted drive uuids contain duplicates"));
    }
  }
  Ok(())
}

pub(super) async fn read_meta_raw(
  meta_store: &NodePoolMetaStore,
  raw_key: &str,
) -> Result<Option<Vec<u8>>> {
  let key = ObjKey::parse(raw_key)
    .map_err(|err| Error::Server(format!("invalid metadata key `{raw_key}`: {err}")))?;
  match meta_store.get(&key).await {
    Ok(obj) => Ok(Some(obj.data)),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(Error::Server(format!("read `{raw_key}` failed: {err}"))),
  }
}

pub(super) async fn persist_or_verify_init_intent(
  meta_store: &NodePoolMetaStore,
  wanted: &PoolInitIntent,
  writer_id: u64,
  stop: &Shutdown,
) -> Result<PoolInitIntent> {
  let key = ObjKey::parse(POOL_INIT_INTENT_KEY)
    .map_err(|err| Error::Server(format!("invalid init intent key: {err}")))?;
  let encoded = encode_pool_init_intent(wanted);
  for attempt in 0..MAX_PERSIST_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    match meta_store.put(&key, &encoded, PutCond::if_absent()).await {
      Ok(_) => return Ok(wanted.clone()),
      Err(err) if err.is_transient_conflict() => {
        match read_meta_raw(meta_store, POOL_INIT_INTENT_KEY).await {
          Ok(Some(raw)) => {
            let existing = decode_pool_init_intent(&raw)?;
            if existing != *wanted {
              return Err(mismatch(
                "persisted init intent conflicts with admitted drives",
              ));
            }
            return Ok(existing);
          }
          Ok(None) => {
            if attempt + 1 < MAX_PERSIST_ATTEMPTS {
              cold_start_backoff(writer_id, attempt, stop).await?;
            }
          }
          Err(err) => {
            if attempt + 1 < MAX_PERSIST_ATTEMPTS {
              cold_start_backoff(writer_id, attempt, stop).await?;
            } else {
              return Err(err);
            }
          }
        }
      }
      Err(err) => {
        return Err(Error::Server(format!(
          "persist {POOL_INIT_INTENT_KEY} failed: {err}"
        )));
      }
    }
  }
  Err(Error::Server(String::from(
    "persist pool_init failed after concurrent retries",
  )))
}
