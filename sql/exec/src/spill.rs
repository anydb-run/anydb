//! Asynchronous per-core spill manager.
//!
//! A sealed run is a `tier_codec` frame (CRC32C plus adaptive LZ4) holding
//! column values, optionally followed by an independently CRC32C-protected
//! static filter. The filter is only consulted after its checksum matches,
//! because the borrowed `xor_filter` views validate layout, not fingerprints.
//! A mismatch drops the filter and falls back to scanning the run.
//!
//! The manager registers with the core scheduler so a cancelled statement's
//! runs are released by `Drop`, which also unregisters the hook. The reclaim
//! callback never touches a live manager: an operator owns its runs until it
//! is dropped, so a slow merge cannot lose its partitions to an idle tick.

use core::{
  cell::{Cell, Ref, RefCell, RefMut},
  future::Future,
};
use std::{collections::VecDeque, fs, path::PathBuf, rc::Rc};

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_sql_dialect::SqlDialect;
use crc32c_simd::crc32c;
use hio::fs::remove_file;
use ihash::HashMap;
use tier_codec::{CodecKind, DEFAULT_MAX_FRAME_RAW_BYTES, LocalTierCodec, TierProfile};

use crate::{
  chunk::{DataChunk, DataRow},
  context::{ExecBackend, ExecContext},
  error::{Error, Result},
  eval::SysViewHostSpi,
  runtime_filter::{RuntimeFilter, canonical_hash, probe_blob},
};

const SPILL_FRAME_OVERHEAD: usize = 1 + 4 + 4;

thread_local! {
  static SPILL_TIER_CODEC: RefCell<Option<LocalTierCodec>> = const { RefCell::new(None) };
}

fn with_spill_codec<T>(f: impl FnOnce(&mut LocalTierCodec) -> Result<T>) -> Result<T> {
  let mut f = Some(f);
  if let Ok(Some(res)) = SPILL_TIER_CODEC.try_with(|cell| {
    let Ok(mut slot) = cell.try_borrow_mut() else {
      return None;
    };
    if slot.is_none() {
      match LocalTierCodec::new() {
        Ok(codec) => *slot = Some(codec),
        Err(err) => return Some(Err(Error::Frame(Box::new(err)))),
      }
    }
    let codec = slot.as_mut()?;
    let func = f.take()?;
    Some(func(codec))
  }) {
    return res;
  }
  let mut codec = LocalTierCodec::new()?;
  let Some(func) = f.take() else {
    return Err(Error::CorruptSpill("spill codec closure consumed"));
  };
  func(&mut codec)
}

/// Packs one spill block into a CRC32C-verified `tier_codec` frame.
pub(crate) fn pack_spill_frame(payload: &[u8]) -> Result<Vec<u8>> {
  if payload.len() > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(Error::CorruptSpill("spill block exceeds max frame size"));
  }
  let raw_len = u32::try_from(payload.len())
    .map_err(|_| Error::CorruptSpill("spill block exceeds u32 length"))?;
  with_spill_codec(|codec| {
    let encoded = codec.encode_ref(payload, TierProfile::Hot, false)?;
    let body_len = 5 + encoded.payload.len();
    let mut out = Vec::with_capacity(body_len + 4);
    out.push(encoded.codec.tag());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(encoded.payload);
    let sum = crc32c(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
  })
}

/// Verifies CRC32C and unpacks one spill block frame.
pub(crate) fn unpack_spill_frame(raw: &[u8]) -> Result<Vec<u8>> {
  if raw.len() < SPILL_FRAME_OVERHEAD {
    return Err(Error::CorruptSpill("spill frame truncated"));
  }
  let body_end = raw.len() - 4;
  let expected_crc = u32::from_le_bytes([
    raw[body_end],
    raw[body_end + 1],
    raw[body_end + 2],
    raw[body_end + 3],
  ]);
  if crc32c(&raw[..body_end]) != expected_crc {
    return Err(Error::CorruptSpill("spill frame crc32c mismatch"));
  }
  let kind = CodecKind::from_tag(raw[0])?;
  let raw_len = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
  if raw_len > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(Error::CorruptSpill("spill frame raw length exceeds limit"));
  }
  let payload = &raw[5..body_end];
  if kind == CodecKind::Raw && raw_len != payload.len() {
    return Err(Error::CorruptSpill("spill raw frame length mismatch"));
  }
  with_spill_codec(|codec| Ok(codec.decode(kind, payload, raw_len)?))
}

include!("spill/device.rs");

include!("spill/manager.rs");

include!("spill/reader.rs");

include!("spill/codec.rs");
