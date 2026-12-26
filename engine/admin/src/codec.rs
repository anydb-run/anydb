//! Columnar `icode` codecs for R03 `usage_pub` (`13`) payloads.
//!
//! Every persisted manifest and user detail map uses `icode::encode` and
//! `icode::decode_with_budget` prefixed with a 4-byte format tag, removing the
//! legacy 65535-byte v1 envelope cap and encoding counters as compact
//! variable-width columns.

use crate::{
  error::{Error, Result},
  model::{UsageDetail, UsageGapStatus, UsageManifest, UsageReading},
};

/// Magic and format version tag for `UsagePubRow.manifest` payloads.
const MANIFEST_MAGIC_V1: &[u8; 4] = b"UPM\x01";

/// Magic and format version tag for `UsagePubRow.detail` payloads.
const DETAIL_MAGIC_V1: &[u8; 4] = b"UPD\x01";

/// Upper bound on participant user entries decoded from one manifest or detail map.
const MAX_MANIFEST_USER_CNT: usize = 1_000_000;

/// Logical allocation budget covering up to [`MAX_MANIFEST_USER_CNT`] entries.
const MAX_USAGE_DECODE_BYTES: usize = 128 * 1024 * 1024;

#[inline]
fn corrupt<E>(_: E) -> Error {
  Error::Corrupt
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
enum WireGapStatus {
  #[default]
  Confirmed,
  Missing,
  Unconfirmed,
}

impl From<UsageGapStatus> for WireGapStatus {
  #[inline]
  fn from(value: UsageGapStatus) -> Self {
    match value {
      UsageGapStatus::Confirmed => Self::Confirmed,
      UsageGapStatus::Missing => Self::Missing,
      UsageGapStatus::Unconfirmed => Self::Unconfirmed,
    }
  }
}

impl From<WireGapStatus> for UsageGapStatus {
  #[inline]
  fn from(value: WireGapStatus) -> Self {
    match value {
      WireGapStatus::Confirmed => Self::Confirmed,
      WireGapStatus::Missing => Self::Missing,
      WireGapStatus::Unconfirmed => Self::Unconfirmed,
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
#[icode(default)]
struct WireReading {
  as_of_ms: u64,
  read_row_cnt: u64,
  write_row_cnt: u64,
  storage_byte: u64,
  read_byte: u64,
  write_byte: u64,
  data_byte: u64,
  meta_byte: u64,
  gap: WireGapStatus,
}

impl From<UsageReading> for WireReading {
  #[inline]
  fn from(reading: UsageReading) -> Self {
    Self {
      as_of_ms: reading.as_of_ms,
      read_row_cnt: reading.read_row_cnt,
      write_row_cnt: reading.write_row_cnt,
      storage_byte: reading.storage_byte,
      read_byte: reading.read_byte,
      write_byte: reading.write_byte,
      data_byte: reading.data_byte,
      meta_byte: reading.meta_byte,
      gap: reading.gap.into(),
    }
  }
}

impl From<WireReading> for UsageReading {
  #[inline]
  fn from(wire: WireReading) -> Self {
    Self {
      as_of_ms: wire.as_of_ms,
      read_row_cnt: wire.read_row_cnt,
      write_row_cnt: wire.write_row_cnt,
      storage_byte: wire.storage_byte,
      read_byte: wire.read_byte,
      write_byte: wire.write_byte,
      data_byte: wire.data_byte,
      meta_byte: wire.meta_byte,
      gap: wire.gap.into(),
    }
  }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
#[icode(default)]
struct WireManifest<'a> {
  name: &'a str,
  usage: Option<WireReading>,
  user_li: Vec<u64>,
  source: u64,
  revision: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
#[icode(default)]
struct WireDetailEntry {
  user_id: u64,
  usage: WireReading,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, icode::Encode, icode::Decode)]
#[icode(default)]
struct WireDetailMap {
  entry_li: Vec<WireDetailEntry>,
}

fn check_strict_user_ids(user_li: &[u64]) -> Result<()> {
  if user_li.len() > MAX_MANIFEST_USER_CNT {
    return Err(Error::Corrupt);
  }
  let mut prev_uid = 0_u64;
  for &uid in user_li {
    if uid <= prev_uid {
      return Err(Error::Corrupt);
    }
    prev_uid = uid;
  }
  Ok(())
}

/// Encodes one [`UsageManifest`] into a compact columnar payload.
pub fn encode_usage_manifest(manifest: &UsageManifest) -> Result<Vec<u8>> {
  if manifest.user_li.len() > MAX_MANIFEST_USER_CNT {
    return Err(Error::Corrupt);
  }
  let wire = WireManifest {
    name: manifest.name.as_str(),
    usage: manifest.usage.map(WireReading::from),
    user_li: manifest.user_li.clone(),
    source: manifest.source,
    revision: manifest.revision,
  };
  let body = icode::encode(&wire);
  let mut out = Vec::with_capacity(MANIFEST_MAGIC_V1.len() + body.len());
  out.extend_from_slice(MANIFEST_MAGIC_V1);
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes one [`UsageManifest`] from its columnar payload, rejecting legacy formats
/// and invalid or unsorted user lists.
pub fn decode_usage_manifest(raw: &[u8]) -> Result<UsageManifest> {
  let body = raw.strip_prefix(MANIFEST_MAGIC_V1).ok_or(Error::Corrupt)?;
  let wire: WireManifest<'_> =
    icode::decode_with_budget(body, MAX_MANIFEST_USER_CNT, MAX_USAGE_DECODE_BYTES)
      .map_err(corrupt)?;
  check_strict_user_ids(&wire.user_li)?;
  Ok(UsageManifest {
    name: wire.name.to_owned(),
    usage: wire.usage.map(UsageReading::from),
    user_li: wire.user_li,
    source: wire.source,
    revision: wire.revision,
  })
}

/// Encodes sorted `(user_id, UsageDetail)` entries for `UsagePubRow.detail`.
pub fn encode_usage_detail_map(entry_li: &[(u64, UsageDetail)]) -> Result<Vec<u8>> {
  if entry_li.len() > MAX_MANIFEST_USER_CNT {
    return Err(Error::Corrupt);
  }
  let wire_entries: Vec<WireDetailEntry> = entry_li
    .iter()
    .map(|&(user_id, detail)| WireDetailEntry {
      user_id,
      usage: WireReading::from(detail.usage),
    })
    .collect();
  let wire = WireDetailMap {
    entry_li: wire_entries,
  };
  let body = icode::encode(&wire);
  let mut out = Vec::with_capacity(DETAIL_MAGIC_V1.len() + body.len());
  out.extend_from_slice(DETAIL_MAGIC_V1);
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes sorted `(user_id, UsageDetail)` entries from `UsagePubRow.detail`,
/// validating non-zero strictly increasing `user_id` values.
pub fn decode_usage_detail_map(raw: &[u8]) -> Result<Vec<(u64, UsageDetail)>> {
  let body = raw.strip_prefix(DETAIL_MAGIC_V1).ok_or(Error::Corrupt)?;
  let wire: WireDetailMap =
    icode::decode_with_budget(body, MAX_MANIFEST_USER_CNT, MAX_USAGE_DECODE_BYTES)
      .map_err(corrupt)?;
  if wire.entry_li.len() > MAX_MANIFEST_USER_CNT {
    return Err(Error::Corrupt);
  }
  let mut prev_uid = 0_u64;
  let mut out = Vec::with_capacity(wire.entry_li.len());
  for entry in wire.entry_li {
    if entry.user_id <= prev_uid {
      return Err(Error::Corrupt);
    }
    prev_uid = entry.user_id;
    out.push((
      entry.user_id,
      UsageDetail {
        usage: entry.usage.into(),
      },
    ));
  }
  Ok(out)
}
