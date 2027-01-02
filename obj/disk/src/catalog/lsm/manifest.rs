//! Wire manifest encoding, decoding, and segment ordering for [`super::CatalogLsm`].

use std::cmp::Ordering;

use anydb_spi_obj::{ObjErr, ObjResult};
use icode::{Decode, Encode};

use super::LsmSegment;
use crate::catalog::{ActiveSegBoundary, SegTableRef, validate_seg_ref};

const MAN_MAGIC: [u8; 4] = *b"CMAN";
const MAN_VERSION: u16 = 4;
const MAN_MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Encode, Decode)]
pub(super) struct ManifestSegMeta {
  pub(super) level: u8,
  pub(super) seg_gen: u64,
  pub(super) min_key: Vec<u8>,
  pub(super) max_key: Vec<u8>,
}

#[derive(Debug, Clone, Default, Encode, Decode)]
pub(super) struct ManifestBody {
  pub(super) manifest_gen: u64,
  pub(super) next_seg_gen: u64,
  pub(super) checkpoint_lsn: u64,
  pub(super) max_version: u64,
  pub(super) live_entries: u64,
  pub(super) segments: Vec<ManifestSegMeta>,
  pub(super) fences: Vec<(String, u64)>,
  pub(super) seg_snap_gen: u64,
  pub(super) seg_log_len: u64,
  pub(super) seg_log_crc: u32,
  pub(super) active_boundary: Option<ActiveSegBoundary>,
  pub(super) seg_tombstones: Vec<(u64, u64)>,
}

pub(super) fn sort_lsm_segments(segments: &mut [LsmSegment]) {
  segments.sort_by(|a, b| match a.level.cmp(&b.level) {
    Ordering::Equal if a.level == 0 => b.seg_gen.cmp(&a.seg_gen),
    Ordering::Equal => match a.min_key.cmp(&b.min_key) {
      Ordering::Equal => b.seg_gen.cmp(&a.seg_gen),
      other => other,
    },
    other => other,
  });
}

pub(super) fn encode_manifest(body: &ManifestBody) -> ObjResult<Vec<u8>> {
  let payload = icode::encode(body);
  anyframe::encode_frame(anyframe::FrameSpec::raw(MAN_MAGIC, MAN_VERSION), &payload)
    .map_err(|err| ObjErr::Backend(format!("encode CMAN failed: {err}").into()))
}

pub(super) fn decode_manifest(raw: &[u8]) -> ObjResult<ManifestBody> {
  let frame =
    anyframe::decode_frame(raw, Some(MAN_MAGIC), 0, MAN_MAX_BYTES).map_err(|err| match err {
      anyframe::Error::UnknownIncompatFlags(flags) => {
        ObjErr::Protocol(format!("unsupported CMAN incompat_flags={flags:#x}").into())
      }
      _ => ObjErr::Corrupt {
        expected: u32::from(MAN_VERSION),
        actual: 0,
      },
    })?;
  if frame.hdr.format_ver != MAN_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(MAN_VERSION),
      actual: u32::from(frame.hdr.format_ver),
    });
  }
  let body: ManifestBody = icode::decode_exact(frame.payload).map_err(|_| ObjErr::Corrupt {
    expected: u32::from(MAN_VERSION),
    actual: 0,
  })?;
  validate_seg_ref(SegTableRef {
    snap_gen: body.seg_snap_gen,
    log_len: body.seg_log_len,
    log_crc: body.seg_log_crc,
  })?;
  Ok(body)
}
