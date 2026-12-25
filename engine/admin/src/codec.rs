//! Compact binary envelope codecs for R03 `usage_pub` (`13`) payloads.
//!
//! Every persisted payload uses [`anydb_base::EnvelopeWriter`]'s forward-compatible
//! envelope (`[ver: u8][flags: u8][core_len: u16_be][core][tlv...]`) so newer
//! writers can append core fields or optional TLVs without breaking older readers.

use anydb_base::{EnvelopeReader, EnvelopeWriter, WireWriter};

use crate::{
  error::{Error, Result},
  model::{UsageDetail, UsageGapStatus, UsageManifest, UsageReading},
};

/// Current envelope format version for `usage_pub` payloads.
pub const CODEC_VERSION: u8 = 1;

/// Upper bound on participant user entries decoded from one manifest.
const MAX_MANIFEST_USER_CNT: usize = 1_000_000;

#[inline]
fn corrupt<E>(_: E) -> Error {
  Error::Corrupt
}

#[inline]
fn encode_gap(w: &mut WireWriter, gap: UsageGapStatus) {
  let tag = match gap {
    UsageGapStatus::Confirmed => 0_u8,
    UsageGapStatus::Missing => 1_u8,
    UsageGapStatus::Unconfirmed => 2_u8,
  };
  w.u8(tag);
}

#[inline]
fn decode_gap(r: &mut EnvelopeReader<'_>) -> Result<UsageGapStatus> {
  match r.core().u8().map_err(corrupt)? {
    0 => Ok(UsageGapStatus::Confirmed),
    1 => Ok(UsageGapStatus::Missing),
    2 => Ok(UsageGapStatus::Unconfirmed),
    _ => Err(Error::Corrupt),
  }
}

fn encode_reading(w: &mut WireWriter, reading: UsageReading) {
  w.u64(reading.as_of_ms);
  w.u64(reading.read_row_cnt);
  w.u64(reading.write_row_cnt);
  w.u64(reading.storage_byte);
  w.u64(reading.read_byte);
  w.u64(reading.write_byte);
  w.u64(reading.data_byte);
  w.u64(reading.meta_byte);
  encode_gap(w, reading.gap);
}

fn decode_reading(env: &mut EnvelopeReader<'_>) -> Result<UsageReading> {
  let as_of_ms = env.core().u64().map_err(corrupt)?;
  let read_row_cnt = env.core().u64().map_err(corrupt)?;
  let write_row_cnt = env.core().u64().map_err(corrupt)?;
  let storage_byte = env.core().u64().map_err(corrupt)?;
  let read_byte = env.core().u64().map_err(corrupt)?;
  let write_byte = env.core().u64().map_err(corrupt)?;
  let data_byte = env.core().u64().map_err(corrupt)?;
  let meta_byte = env.core().u64().map_err(corrupt)?;
  let gap = decode_gap(env)?;
  Ok(UsageReading {
    as_of_ms,
    read_row_cnt,
    write_row_cnt,
    storage_byte,
    read_byte,
    write_byte,
    data_byte,
    meta_byte,
    gap,
  })
}

fn open_envelope(raw: &[u8]) -> Result<EnvelopeReader<'_>> {
  let env = EnvelopeReader::parse(raw).map_err(corrupt)?;
  env.expect_ver(CODEC_VERSION).map_err(corrupt)?;
  Ok(env)
}

fn drain_tlvs(env: &mut EnvelopeReader<'_>) -> Result<()> {
  while env.next_tlv(&[]).map_err(corrupt)?.is_some() {}
  Ok(())
}

/// Encodes one [`UsageManifest`] into a versioned binary envelope.
pub fn encode_usage_manifest(manifest: &UsageManifest) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  core.text(&manifest.name).map_err(corrupt)?;
  match manifest.usage {
    Some(reading) => {
      core.u8(1);
      encode_reading(core, reading);
    }
    None => core.u8(0),
  }
  let user_cnt = u32::try_from(manifest.user_li.len()).map_err(corrupt)?;
  core.u32(user_cnt);
  for &uid in &manifest.user_li {
    core.u64(uid);
  }
  core.u64(manifest.source);
  core.u64(manifest.revision);
  env.finish().map_err(corrupt)
}

/// Decodes one [`UsageManifest`] from a versioned binary envelope.
pub fn decode_usage_manifest(raw: &[u8]) -> Result<UsageManifest> {
  let mut env = open_envelope(raw)?;
  let name = env.core().str_ref().map_err(corrupt)?.to_owned();
  let usage = match env.core().u8().map_err(corrupt)? {
    0 => None,
    1 => Some(decode_reading(&mut env)?),
    _ => return Err(Error::Corrupt),
  };
  let user_cnt = env
    .core()
    .bounded_len(MAX_MANIFEST_USER_CNT)
    .map_err(corrupt)?;
  let need = user_cnt.checked_mul(8).ok_or(Error::Corrupt)?;
  if env.core().remaining() < need {
    return Err(Error::Corrupt);
  }
  let mut user_li = Vec::with_capacity(user_cnt);
  for _ in 0..user_cnt {
    user_li.push(env.core().u64().map_err(corrupt)?);
  }
  let source = env.core().u64().map_err(corrupt)?;
  let revision = env.core().u64().map_err(corrupt)?;
  drain_tlvs(&mut env)?;
  Ok(UsageManifest {
    name,
    usage,
    user_li,
    source,
    revision,
  })
}

/// Encodes one [`UsageDetail`] into a versioned binary envelope.
pub fn encode_usage_detail(detail: &UsageDetail) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  encode_reading(core, detail.usage);
  env.finish().map_err(corrupt)
}

/// Decodes one [`UsageDetail`] from a versioned binary envelope.
pub fn decode_usage_detail(raw: &[u8]) -> Result<UsageDetail> {
  let mut env = open_envelope(raw)?;
  let usage = decode_reading(&mut env)?;
  drain_tlvs(&mut env)?;
  Ok(UsageDetail { usage })
}

/// Encodes sorted `(user_id, UsageDetail)` entries for `UsagePubRow.detail`.
pub fn encode_usage_detail_map(entry_li: &[(u64, UsageDetail)]) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  let cnt = u32::try_from(entry_li.len()).map_err(corrupt)?;
  core.u32(cnt);
  for &(user_id, detail) in entry_li {
    core.u64(user_id);
    encode_reading(core, detail.usage);
  }
  env.finish().map_err(corrupt)
}

/// Decodes sorted `(user_id, UsageDetail)` entries from `UsagePubRow.detail`.
pub fn decode_usage_detail_map(raw: &[u8]) -> Result<Vec<(u64, UsageDetail)>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let mut env = open_envelope(raw)?;
  let cnt = env
    .core()
    .bounded_len(MAX_MANIFEST_USER_CNT)
    .map_err(corrupt)?;
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let user_id = env.core().u64().map_err(corrupt)?;
    let usage = decode_reading(&mut env)?;
    out.push((user_id, UsageDetail { usage }));
  }
  drain_tlvs(&mut env)?;
  Ok(out)
}
