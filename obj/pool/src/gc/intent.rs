//! Persistent GC intent wire format for [`super`].

use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use icode::{Decode, Encode};

use super::OBJ_GC_PREFIX;
use crate::{
  catalog::{finish_frame, verify_frame},
  error::{PoolErr, PoolResult},
};

const GC_MAGIC: [u8; 4] = *b"PGCI";
const GC_VERSION: u16 = 2;

#[derive(Debug, Clone, Default, PartialEq, Eq, Encode, Decode)]
pub(super) enum GcOrigin {
  #[default]
  Unpublished,
  Obsolete,
  UnpublishedInflight,
  UnpublishedConfirmed,
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub(super) struct GcIntent {
  pub(super) pool_id: u32,
  pub(super) set_id: u32,
  pub(super) version: u64,
  pub(super) chunk_cnt: u32,
  pub(super) key: String,
  #[icode(default)]
  pub(super) origin: GcOrigin,
  #[icode(default)]
  pub(super) next_chunk_idx: u32,
}

impl GcIntent {
  pub(super) fn encode(&self) -> Vec<u8> {
    let payload = icode::encode(self);
    let mut out = Vec::with_capacity(6 + payload.len() + 4);
    out.extend_from_slice(&GC_MAGIC);
    out.extend_from_slice(&GC_VERSION.to_le_bytes());
    out.extend_from_slice(&payload);
    finish_frame(out)
  }

  pub(super) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, GC_MAGIC, GC_VERSION)?;
    icode::decode(body).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(GC_VERSION),
        actual: 0,
      })
    })
  }
}

/// Versioned intent update treating an absent key or concurrent version change as `Ok(false)`.
pub(super) async fn persist_intent_if_version<M: ObjStore>(
  meta: &M,
  key: &ObjKey,
  version: u64,
  intent: &GcIntent,
) -> PoolResult<bool> {
  match meta
    .put(
      key,
      &intent.encode(),
      PutCond::if_version(version).with_codec(CodecKind::Raw),
    )
    .await
  {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound | ObjErr::VersionConflict { .. }) => Ok(false),
    Err(err) => Err(err.into()),
  }
}

/// Versioned meta delete treating an absent key or a concurrent version change as success.
pub(super) async fn delete_if_version_idempotent<M: ObjStore>(
  meta: &M,
  key: &ObjKey,
  version: u64,
) -> PoolResult<()> {
  match meta.delete(key, DeleteCond::if_version(version)).await {
    Ok(_) | Err(ObjErr::NotFound | ObjErr::VersionConflict { .. }) => Ok(()),
    Err(err) => Err(err.into()),
  }
}

pub(super) fn gc_intent_key(defer_grace: bool, version: u64, key: &ObjKey) -> PoolResult<ObjKey> {
  let bucket = u8::from(defer_grace);
  Ok(ObjKey::parse(&format!(
    "{OBJ_GC_PREFIX}{bucket}/{version:016x}/{}",
    key.as_str()
  ))?)
}
