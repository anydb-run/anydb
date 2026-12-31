//! Wire messages and method identifiers for `blob_pack` batch, needle, and compaction RPCs.

use anydb_spi_obj::{
  ObjKey, ObjResult, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec,
};

use crate::proto::{
  MetaMsg, OBJ_WIRE_VERSION, WireCond, WireCondRef, decode_cond_fields, encode_cond_fields,
  validate_wire_version,
};

/// `put_packed_batch(pack_key, pack_id, items, cond) -> PackSealResult` (unary <= 4 MiB).
pub const M_PUT_PACKED_BATCH: u32 = 17;
/// `get_packed_needle_at(pack_key, needle) -> bytes`.
pub const M_GET_PACKED_NEEDLE: u32 = 18;
/// `range_read_packed_needle_at(pack_key, needle, range) -> bytes`.
pub const M_RANGE_READ_PACKED_NEEDLE: u32 = 19;
/// `compact_packed_volume(old_key, new_key, new_pack_id, live_blob_ids, cond) -> Option<PackSealResult>`.
pub const M_COMPACT_PACKED_VOLUME: u32 = 20;
/// Multi-frame streamed `put_packed_batch` for batches exceeding `MAX_SMALL_OBJ_BYTE`.
pub const M_PUT_PACKED_STREAM: u32 = 21;
/// `record_pack_stat_delta` / `record_blob_ref_delta` forwarding to a remote target.
pub const M_RECORD_STAT_DELTA: u32 = 22;
/// `delete_empty_pack(key, cond) -> bool` absorbing dead pack bytes on deletion.
pub const M_DELETE_EMPTY_PACK: u32 = 23;

impl WireCond {
  pub(crate) fn to_cond(&self) -> ObjResult<PutCond> {
    decode_cond_fields(WireCondRef {
      match_tag: self.match_tag,
      expected_version: self.expected_version,
      has_fence: self.has_fence,
      fence_scope: &self.fence_scope,
      fence_epoch: self.fence_epoch,
      codec_tag: self.codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class_tag: self.stream_class,
    })
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct PackedNeedleMsg {
  pub(crate) blob_id: u64,
  pub(crate) pack_id: u64,
  pub(crate) offset: u64,
  pub(crate) len: u32,
}

impl PackedNeedleMsg {
  pub(crate) const fn from_spi(n: PackedNeedleRef) -> Self {
    Self {
      blob_id: n.blob_id,
      pack_id: n.pack_id,
      offset: n.offset,
      len: n.len,
    }
  }

  pub(crate) const fn into_spi(self) -> PackedNeedleRef {
    PackedNeedleRef {
      blob_id: self.blob_id,
      pack_id: self.pack_id,
      offset: self.offset,
      len: self.len,
    }
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct PackItemMsg {
  pub(crate) blob_id: u64,
  pub(crate) data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct PutPackedBatchReq {
  pub(crate) drive_id: u16,
  pub(crate) wire_ver: u16,
  pub(crate) pack_key: String,
  pub(crate) pack_id: u64,
  pub(crate) items: Vec<PackItemMsg>,
  pub(crate) cond: WireCond,
}

impl PutPackedBatchReq {
  pub(crate) fn from_args(
    drive_id: u16,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: &PutCond,
  ) -> Self {
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      pack_key: pack_key.as_str().to_owned(),
      pack_id,
      items: items
        .iter()
        .map(|it| PackItemMsg {
          blob_id: it.blob_id,
          data: it.data.to_vec(),
        })
        .collect(),
      cond: encode_cond_fields(cond),
    }
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct PutPackedStreamInitMsg {
  pub(crate) drive_id: u16,
  pub(crate) wire_ver: u16,
  pub(crate) idem_key: u64,
  pub(crate) pack_key: String,
  pub(crate) pack_id: u64,
  pub(crate) item_cnt: u32,
  pub(crate) cond: WireCond,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct PutPackedStreamItemMsg {
  pub(crate) seq: u32,
  pub(crate) blob_id: u64,
  pub(crate) data: Vec<u8>,
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct PackSealResp {
  pub(crate) meta: MetaMsg,
  pub(crate) pack_id: u64,
  pub(crate) live_bytes: u64,
  pub(crate) needles: Vec<PackedNeedleMsg>,
}

impl PackSealResp {
  pub(crate) fn from_result(res: &PackSealResult) -> Self {
    Self {
      meta: MetaMsg::from_meta(&res.meta),
      pack_id: res.pack_id,
      live_bytes: res.live_bytes,
      needles: res
        .needles
        .iter()
        .copied()
        .map(PackedNeedleMsg::from_spi)
        .collect(),
    }
  }

  pub(crate) fn into_result(self) -> ObjResult<PackSealResult> {
    let meta = self.meta.into_meta()?;
    Ok(PackSealResult {
      meta,
      pack_id: self.pack_id,
      live_bytes: self.live_bytes,
      needles: self
        .needles
        .into_iter()
        .map(PackedNeedleMsg::into_spi)
        .collect(),
    })
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct GetPackedNeedleReq {
  pub(crate) drive_id: u16,
  pub(crate) wire_ver: u16,
  pub(crate) pack_key: String,
  pub(crate) needle: PackedNeedleMsg,
}

impl GetPackedNeedleReq {
  pub(crate) fn from_args(drive_id: u16, pack_key: &ObjKey, needle: PackedNeedleRef) -> Self {
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      pack_key: pack_key.as_str().to_owned(),
      needle: PackedNeedleMsg::from_spi(needle),
    }
  }

  pub(crate) fn validate_wire(&self) -> ObjResult<()> {
    validate_wire_version(self.wire_ver)
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct RangeReadPackedNeedleReq {
  pub(crate) drive_id: u16,
  pub(crate) wire_ver: u16,
  pub(crate) pack_key: String,
  pub(crate) needle: PackedNeedleMsg,
  pub(crate) off: u64,
  pub(crate) len: u32,
}

impl RangeReadPackedNeedleReq {
  pub(crate) fn from_args(
    drive_id: u16,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> Self {
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      pack_key: pack_key.as_str().to_owned(),
      needle: PackedNeedleMsg::from_spi(needle),
      off: range.off,
      len: range.len,
    }
  }

  pub(crate) fn validate_wire(&self) -> ObjResult<()> {
    validate_wire_version(self.wire_ver)
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct CompactPackedVolumeReq {
  pub(crate) drive_id: u16,
  pub(crate) wire_ver: u16,
  pub(crate) old_pack_key: String,
  pub(crate) new_pack_key: String,
  pub(crate) new_pack_id: u64,
  pub(crate) live_blob_ids: Vec<u64>,
  pub(crate) cond: WireCond,
}

impl CompactPackedVolumeReq {
  pub(crate) fn from_args(
    drive_id: u16,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: &PutCond,
  ) -> Self {
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      old_pack_key: old_pack_key.as_str().to_owned(),
      new_pack_key: new_pack_key.as_str().to_owned(),
      new_pack_id,
      live_blob_ids: live_blob_ids.to_vec(),
      cond: encode_cond_fields(cond),
    }
  }

  pub(crate) fn validate_wire(&self) -> ObjResult<()> {
    validate_wire_version(self.wire_ver)
  }
}

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
pub(crate) struct CompactPackedVolumeResp {
  pub(crate) sealed: Option<PackSealResp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct RecordStatDeltaReq {
  pub(crate) drive_id: u16,
  pub(crate) wire_ver: u16,
  pub(crate) pack_total_delta: i64,
  pub(crate) pack_live_delta: i64,
  pub(crate) dedup_logical_delta: i64,
  pub(crate) dedup_unique_delta: i64,
}

impl RecordStatDeltaReq {
  pub(crate) const fn new(
    drive_id: u16,
    pack_total_delta: i64,
    pack_live_delta: i64,
    dedup_logical_delta: i64,
    dedup_unique_delta: i64,
  ) -> Self {
    Self {
      drive_id,
      wire_ver: OBJ_WIRE_VERSION,
      pack_total_delta,
      pack_live_delta,
      dedup_logical_delta,
      dedup_unique_delta,
    }
  }
}
