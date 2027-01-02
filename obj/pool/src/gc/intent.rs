//! Persistent GC intent wire format for [`super`].

use anydb_obj_common::{ExtentId, ExtentKeyCodec};
use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use anyframe::{FrameSpec, decode_frame, encode_frame};
use icode::{Decode, Encode};

use crate::error::{PoolErr, PoolResult};

const GC_MAGIC: [u8; 4] = *b"PGCI";
const GC_VERSION: u16 = 3;
const GC_MAX_BYTES: usize = 64 * 1024;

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
  pub(super) origin: GcOrigin,
  pub(super) next_chunk_idx: u32,
}

impl GcIntent {
  pub(super) fn encode(&self) -> PoolResult<Vec<u8>> {
    let payload = icode::encode(self);
    encode_frame(FrameSpec::raw(GC_MAGIC, GC_VERSION), &payload)
      .map_err(|err| PoolErr::Obj(ObjErr::Backend(format!("encode PGCI failed: {err}").into())))
  }

  pub(super) fn decode(raw: &[u8]) -> PoolResult<Self> {
    let frame = decode_frame(raw, Some(GC_MAGIC), 0, GC_MAX_BYTES).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(GC_VERSION),
        actual: 0,
      })
    })?;
    if frame.hdr.format_ver != GC_VERSION {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(GC_VERSION),
        actual: u32::from(frame.hdr.format_ver),
      }));
    }
    icode::decode_exact(frame.payload).map_err(|_| {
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
      &intent.encode()?,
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

pub(super) fn gc_intent_key(
  defer_grace: bool,
  pool_id: PoolId,
  set_id: SetId,
  version: u64,
  key: &ObjKey,
) -> PoolResult<ObjKey> {
  Ok(ExtentKeyCodec::encode_gc_intent_key(
    defer_grace,
    ExtentId::new(pool_id, set_id, version, key),
  )?)
}
