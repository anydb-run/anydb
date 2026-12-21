//! Reserved `<prefix>_sys` admin table IDs and byte-ordered key codecs.
//!
//! Every row uses `b't' || encode_i64(table_id) || b"_r"` in `[208, 216)` inside
//! `ZONE_USAGE` (`[192, 256)`), sitting well above `META_STREAM_END` so admin
//! writes never trigger metadata CDC invalidations and never collide with any
//! business engine keyspace.

use core::str::from_utf8;

use anydb_base::{EngineKind, KeyBound, KeyRange, PrefixRange};
use anydb_catalog::{SystemZone, in_zone, table_prefix_with};
use anydb_tuple::{ID_LEN, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, decode_i64};

/// Frozen management account table: `(org_id u64 BE, login UTF-8) -> 1B`.
///
/// Every freeze, unfreeze and membership lookup addresses one exact
/// `(org_id, login)` key; only paged listings scan the table prefix.
pub const SYS_ADMIN_ACCOUNT_FROZEN: i64 = 211;
/// Published monthly usage table:
/// - `b'm' || org_id (8B) || month (4B) || engine (1B) || db_id (8B)` -> manifest envelope;
/// - `b'u' || org_id (8B) || month (4B) || user_id (8B) || engine (1B) || db_id (8B)` -> detail envelope.
pub const SYS_ADMIN_USAGE_PUB: i64 = 212;

const _: () = assert!(in_zone(SYS_ADMIN_ACCOUNT_FROZEN, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_USAGE_PUB, SystemZone::Usage));
const _: () = assert!(anydb_org::ORG_TABLE_END <= anydb_catalog::SYS_META_VIEW);

const TAG_USAGE_MANIFEST: u8 = b'm';
const TAG_USAGE_DETAIL: u8 = b'u';
const DB_FIELD_LEN: usize = 1 + 8;

/// Strips `b't' || encode_i64(table_id) || b"_r"` without allocating.
#[inline]
fn strip_table_prefix(key: &[u8], table_id: i64) -> Option<&[u8]> {
  if key.len() < PREFIX_LEN
    || key.first().copied() != Some(TABLE_PREFIX)
    || key.get(1 + ID_LEN..PREFIX_LEN) != Some(RECORD_PREFIX_SEP.as_slice())
  {
    return None;
  }
  let id_bytes = key.get(1..1 + ID_LEN)?;
  let encoded = decode_i64(id_bytes).ok()?;
  (encoded == table_id).then(|| key.get(PREFIX_LEN..))?
}

#[inline]
fn read_u32(tail: &[u8], offset: usize) -> Option<u32> {
  let buf: [u8; 4] = tail.get(offset..offset + 4)?.try_into().ok()?;
  Some(u32::from_be_bytes(buf))
}

#[inline]
fn read_u64(tail: &[u8], offset: usize) -> Option<u64> {
  let buf: [u8; 8] = tail.get(offset..offset + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(buf))
}

#[inline]
fn push_db_field(out: &mut Vec<u8>, engine: EngineKind, db_id: u64) {
  out.push(engine as u8);
  out.extend_from_slice(&db_id.to_be_bytes());
}

#[inline]
fn read_db_field(tail: &[u8], offset: usize) -> Option<(EngineKind, u64)> {
  let engine = EngineKind::from_tag(tail.get(offset).copied()?)?;
  let db_id = read_u64(tail, offset + 1)?;
  if db_id == 0 {
    return None;
  }
  Some((engine, db_id))
}

#[inline]
pub fn prefix_range(prefix: Vec<u8>) -> KeyRange {
  PrefixRange::new(&prefix).to_key_range()
}

#[inline]
pub fn scan_range_from(prefix: &[u8], after: Option<&[u8]>) -> KeyRange {
  let (_, end_opt) = PrefixRange::new(prefix).into_bound();
  let start = match after {
    Some(last) => {
      let mut key = Vec::with_capacity(prefix.len() + last.len() + 1);
      key.extend_from_slice(prefix);
      key.extend_from_slice(last);
      key.push(0);
      key
    }
    None => prefix.to_vec(),
  };
  let end = end_opt.map_or(KeyBound::Unbounded, KeyBound::Excluded);
  KeyRange::with_bound(KeyBound::Included(start), end)
}

#[inline]
pub fn frozen_key(org_id: u64, login: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_ACCOUNT_FROZEN, 8 + login.len());
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(login.as_bytes());
  out
}

/// Prefix of every frozen marker belonging to `org_id` for scoped scans.
#[inline]
pub fn frozen_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_ACCOUNT_FROZEN, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

/// Prefix of the whole frozen marker table, used only by platform listings.
#[inline]
pub fn frozen_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ADMIN_ACCOUNT_FROZEN, 0)
}

/// Borrowed organization and login of one frozen account key.
pub struct FrozenKeyPart<'a> {
  pub org_id: u64,
  pub login: &'a str,
}

#[inline]
pub fn parse_frozen_key(key: &[u8]) -> Option<FrozenKeyPart<'_>> {
  let tail = strip_table_prefix(key, SYS_ADMIN_ACCOUNT_FROZEN)?;
  if tail.len() <= 8 {
    return None;
  }
  let org_id = read_u64(tail, 0)?;
  let login = from_utf8(tail.get(8..)?).ok()?;
  if org_id == 0 || login.is_empty() {
    return None;
  }
  Some(FrozenKeyPart { org_id, login })
}

#[inline]
pub fn usage_manifest_prefix(org_id: u64, month: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8 + 4);
  out.push(TAG_USAGE_MANIFEST);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out
}

#[inline]
pub fn usage_manifest_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8);
  out.push(TAG_USAGE_MANIFEST);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn usage_manifest_all_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1);
  out.push(TAG_USAGE_MANIFEST);
  out
}

#[inline]
pub fn usage_manifest_key(org_id: u64, month: u32, engine: EngineKind, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8 + 4 + DB_FIELD_LEN);
  out.push(TAG_USAGE_MANIFEST);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  push_db_field(&mut out, engine, db_id);
  out
}

/// Decoded usage manifest key fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UsageManifestKeyPart {
  pub org_id: u64,
  pub month: u32,
  pub engine: EngineKind,
  pub db_id: u64,
}

#[inline]
pub fn parse_usage_manifest_key(key: &[u8]) -> Option<UsageManifestKeyPart> {
  let tail = strip_table_prefix(key, SYS_ADMIN_USAGE_PUB)?;
  if tail.len() != 1 + 8 + 4 + DB_FIELD_LEN || tail.first().copied() != Some(TAG_USAGE_MANIFEST) {
    return None;
  }
  let (engine, db_id) = read_db_field(tail, 13)?;
  Some(UsageManifestKeyPart {
    org_id: read_u64(tail, 1)?,
    month: read_u32(tail, 9)?,
    engine,
    db_id,
  })
}

#[inline]
pub fn usage_detail_prefix(org_id: u64, month: u32, user_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8 + 4 + 8);
  out.push(TAG_USAGE_DETAIL);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out
}

#[inline]
pub fn usage_detail_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8);
  out.push(TAG_USAGE_DETAIL);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn usage_detail_all_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1);
  out.push(TAG_USAGE_DETAIL);
  out
}

#[inline]
pub fn usage_detail_key(
  org_id: u64,
  month: u32,
  user_id: u64,
  engine: EngineKind,
  db_id: u64,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8 + 4 + 8 + DB_FIELD_LEN);
  out.push(TAG_USAGE_DETAIL);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  push_db_field(&mut out, engine, db_id);
  out
}

/// Decoded usage detail key fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UsageDetailKeyPart {
  pub org_id: u64,
  pub month: u32,
  pub user_id: u64,
  pub engine: EngineKind,
  pub db_id: u64,
}

#[inline]
pub fn parse_usage_detail_key(key: &[u8]) -> Option<UsageDetailKeyPart> {
  let tail = strip_table_prefix(key, SYS_ADMIN_USAGE_PUB)?;
  if tail.len() != 1 + 8 + 4 + 8 + DB_FIELD_LEN || tail.first().copied() != Some(TAG_USAGE_DETAIL)
  {
    return None;
  }
  let (engine, db_id) = read_db_field(tail, 21)?;
  Some(UsageDetailKeyPart {
    org_id: read_u64(tail, 1)?,
    month: read_u32(tail, 9)?,
    user_id: read_u64(tail, 13)?,
    engine,
    db_id,
  })
}
