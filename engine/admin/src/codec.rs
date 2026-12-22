//! Compact binary envelope codecs for `<prefix>_sys` table 212.
//!
//! Every persisted payload uses [`anydb_catalog::wire`]'s forward-compatible
//! envelope (`[ver: u8][flags: u8][core_len: u16_be][core][tlv...]`) so newer
//! writers can append core fields or optional TLVs without breaking older
//! readers.

use anydb_base::{EnvelopeReader, EnvelopeWriter};
use anydb_catalog::wire::{Reader, Writer};

use crate::{
  error::{Error, Result},
  model::{UsageDetail, UsageGapStatus, UsageManifest, UsageReading},
};

/// Current envelope format version for table 212.
pub const CODEC_VERSION: u8 = 1;

/// Upper bound on participant user entries decoded from one manifest.
const MAX_MANIFEST_USER_CNT: usize = 1_000_000;

#[inline]
fn corrupt<E>(_: E) -> Error {
  Error::Corrupt
}

#[inline]
fn encode_gap(w: &mut Writer, gap: UsageGapStatus) {
  let tag = match gap {
    UsageGapStatus::Confirmed => 0_u8,
    UsageGapStatus::Missing => 1_u8,
    UsageGapStatus::Unconfirmed => 2_u8,
  };
  w.u8(tag);
}

#[inline]
fn decode_gap(r: &mut Reader<'_>) -> Result<UsageGapStatus> {
  match r.u8().map_err(corrupt)? {
    0 => Ok(UsageGapStatus::Confirmed),
    1 => Ok(UsageGapStatus::Missing),
    2 => Ok(UsageGapStatus::Unconfirmed),
    _ => Err(Error::Corrupt),
  }
}

fn encode_reading(w: &mut Writer, reading: UsageReading) {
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

fn decode_reading(r: &mut Reader<'_>) -> Result<UsageReading> {
  Ok(UsageReading {
    as_of_ms: r.u64().map_err(corrupt)?,
    read_row_cnt: r.u64().map_err(corrupt)?,
    write_row_cnt: r.u64().map_err(corrupt)?,
    storage_byte: r.u64().map_err(corrupt)?,
    read_byte: r.u64().map_err(corrupt)?,
    write_byte: r.u64().map_err(corrupt)?,
    data_byte: r.u64().map_err(corrupt)?,
    meta_byte: r.u64().map_err(corrupt)?,
    gap: decode_gap(r)?,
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
  let mut r = Reader::from_wire(*env.core());
  let name = r.str_ref().map_err(corrupt)?.to_owned();
  let usage = match r.u8().map_err(corrupt)? {
    0 => None,
    1 => Some(decode_reading(&mut r)?),
    _ => return Err(Error::Corrupt),
  };
  let user_cnt = r.bounded_len(MAX_MANIFEST_USER_CNT).map_err(corrupt)?;
  let need = user_cnt.checked_mul(8).ok_or(Error::Corrupt)?;
  if r.remaining() < need {
    return Err(Error::Corrupt);
  }
  let mut user_li = Vec::with_capacity(user_cnt);
  for _ in 0..user_cnt {
    user_li.push(r.u64().map_err(corrupt)?);
  }
  let source = r.u64().map_err(corrupt)?;
  let revision = r.u64().map_err(corrupt)?;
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
  let mut r = Reader::from_wire(*env.core());
  let usage = decode_reading(&mut r)?;
  drain_tlvs(&mut env)?;
  Ok(UsageDetail { usage })
}
