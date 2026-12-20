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

/// CPU group definition table: `group_id (u32 BE) -> cpu_ms (u32 BE)`.
pub const SYS_ADMIN_GROUP: i64 = 208;
/// Organization CPU group grant table:
/// - `b'p' || org_id (u64 BE) || group_id (u32 BE) -> 1B` (primary row);
/// - `b'r' || group_id (u32 BE) || org_id (u64 BE) -> 1B` (reverse index).
pub const SYS_ADMIN_GROUP_ORG: i64 = 209;
/// User CPU group selection table:
/// - `b'p' || org_id (u64 BE) || user_id (u64 BE) || group_id (u32 BE) -> 1B` (primary row);
/// - `b'r' || org_id (u64 BE) || group_id (u32 BE) || user_id (u64 BE) -> 1B` (reverse index).
pub const SYS_ADMIN_GROUP_USER: i64 = 210;
/// Frozen management account table: `(org_id u64 BE, login UTF-8) -> 1B`.
///
/// Every freeze, unfreeze and membership lookup addresses one exact
/// `(org_id, login)` key; only paged listings scan the table prefix.
pub const SYS_ADMIN_ACCOUNT_FROZEN: i64 = 211;
/// Published monthly usage table:
/// - `b'm' || org_id (8B) || month (4B) || engine (1B) || db_id (8B)` -> manifest envelope;
/// - `b'u' || org_id (8B) || month (4B) || user_id (8B) || engine (1B) || db_id (8B)` -> detail envelope.
pub const SYS_ADMIN_USAGE_PUB: i64 = 212;
/// Published monthly bill table:
/// `org_id (8B) || month (4B) || engine (1B) || db_id (8B) -> bill envelope`.
pub const SYS_ADMIN_BILL: i64 = 213;
/// Published monthly payment table: `org_id (8B) || month (4B) || tx_id -> payment envelope`.
pub const SYS_ADMIN_PAYMENT: i64 = 214;
/// Organization scheduling weight table: `org_id (u64 BE) -> weight (u32 BE)`.
pub const SYS_ADMIN_ORG_WEIGHT: i64 = 215;

const _: () = assert!(in_zone(SYS_ADMIN_GROUP, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_GROUP_ORG, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_GROUP_USER, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_ACCOUNT_FROZEN, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_USAGE_PUB, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_BILL, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_PAYMENT, SystemZone::Usage));
const _: () = assert!(in_zone(SYS_ADMIN_ORG_WEIGHT, SystemZone::Usage));
const _: () = assert!(SYS_ADMIN_GROUP >= anydb_usage::SYS_USAGE_TABLE_END);
const _: () = assert!(anydb_org::ORG_TABLE_END <= anydb_catalog::SYS_META_VIEW);
const _: () = assert!(SYS_ADMIN_ORG_WEIGHT > SYS_ADMIN_PAYMENT);

/// Fixed 1-byte subspace tag separating primary rows in tables 209 and 210.
pub const TAG_GROUP_PRIMARY: u8 = b'p';
/// Fixed 1-byte subspace tag separating reverse index rows in tables 209 and 210.
pub const TAG_GROUP_REVERSE: u8 = b'r';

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
pub fn group_key(group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP, 4);
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ADMIN_GROUP, 0)
}

#[inline]
pub fn parse_group_key(key: &[u8]) -> Option<u32> {
  let tail = strip_table_prefix(key, SYS_ADMIN_GROUP)?;
  if tail.len() != 4 {
    return None;
  }
  read_u32(tail, 0)
}

#[inline]
pub fn group_org_key(org_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1 + 8 + 4);
  out.push(TAG_GROUP_PRIMARY);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1 + 8);
  out.push(TAG_GROUP_PRIMARY);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn group_org_all_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1);
  out.push(TAG_GROUP_PRIMARY);
  out
}

#[inline]
pub fn parse_group_org_key(key: &[u8]) -> Option<(u64, u32)> {
  let tail = strip_table_prefix(key, SYS_ADMIN_GROUP_ORG)?;
  if tail.len() != 1 + 8 + 4 || tail.first().copied() != Some(TAG_GROUP_PRIMARY) {
    return None;
  }
  Some((read_u64(tail, 1)?, read_u32(tail, 9)?))
}

#[inline]
pub fn group_org_reverse_prefix(group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1 + 4);
  out.push(TAG_GROUP_REVERSE);
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_org_reverse_all_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1);
  out.push(TAG_GROUP_REVERSE);
  out
}

#[inline]
pub fn group_org_reverse_key(org_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 1 + 4 + 8);
  out.push(TAG_GROUP_REVERSE);
  out.extend_from_slice(&group_id.to_be_bytes());
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn parse_group_org_reverse_key(key: &[u8]) -> Option<(u32, u64)> {
  let tail = strip_table_prefix(key, SYS_ADMIN_GROUP_ORG)?;
  if tail.len() != 1 + 4 + 8 || tail.first().copied() != Some(TAG_GROUP_REVERSE) {
    return None;
  }
  Some((read_u32(tail, 1)?, read_u64(tail, 5)?))
}

#[inline]
pub fn group_user_key(org_id: u64, user_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1 + 8 + 8 + 4);
  out.push(TAG_GROUP_PRIMARY);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_prefix(org_id: u64, user_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1 + 8 + 8);
  out.push(TAG_GROUP_PRIMARY);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1 + 8);
  out.push(TAG_GROUP_PRIMARY);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_all_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1);
  out.push(TAG_GROUP_PRIMARY);
  out
}

/// Decoded `(org, user, group)` primary key fields.
pub type GroupUserKey = (u64, u64, u32);

#[inline]
pub fn parse_group_user_key(key: &[u8]) -> Option<GroupUserKey> {
  let tail = strip_table_prefix(key, SYS_ADMIN_GROUP_USER)?;
  if tail.len() != 1 + 8 + 8 + 4 || tail.first().copied() != Some(TAG_GROUP_PRIMARY) {
    return None;
  }
  Some((read_u64(tail, 1)?, read_u64(tail, 9)?, read_u32(tail, 17)?))
}

#[inline]
pub fn group_user_reverse_prefix(org_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1 + 8 + 4);
  out.push(TAG_GROUP_REVERSE);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_reverse_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1 + 8);
  out.push(TAG_GROUP_REVERSE);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_reverse_all_prefix() -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1);
  out.push(TAG_GROUP_REVERSE);
  out
}

#[inline]
pub fn group_user_reverse_key(org_id: u64, group_id: u32, user_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 1 + 8 + 4 + 8);
  out.push(TAG_GROUP_REVERSE);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&group_id.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out
}

#[inline]
pub fn parse_group_user_reverse_key(key: &[u8]) -> Option<(u64, u32, u64)> {
  let tail = strip_table_prefix(key, SYS_ADMIN_GROUP_USER)?;
  if tail.len() != 1 + 8 + 4 + 8 || tail.first().copied() != Some(TAG_GROUP_REVERSE) {
    return None;
  }
  Some((read_u64(tail, 1)?, read_u32(tail, 9)?, read_u64(tail, 13)?))
}

#[inline]
pub fn org_weight_key(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_ORG_WEIGHT, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn parse_org_weight_key(key: &[u8]) -> Option<u64> {
  let tail = strip_table_prefix(key, SYS_ADMIN_ORG_WEIGHT)?;
  if tail.len() != 8 {
    return None;
  }
  read_u64(tail, 0)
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

#[inline]
pub fn bill_prefix(org_id: u64, month: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_BILL, 8 + 4);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out
}

#[inline]
pub fn bill_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_BILL, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn bill_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ADMIN_BILL, 0)
}

#[inline]
pub fn bill_key(org_id: u64, month: u32, engine: EngineKind, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_BILL, 8 + 4 + DB_FIELD_LEN);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  push_db_field(&mut out, engine, db_id);
  out
}

/// Decoded bill key fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BillKeyPart {
  pub org_id: u64,
  pub month: u32,
  pub engine: EngineKind,
  pub db_id: u64,
}

#[inline]
pub fn parse_bill_key(key: &[u8]) -> Option<BillKeyPart> {
  let tail = strip_table_prefix(key, SYS_ADMIN_BILL)?;
  if tail.len() != 8 + 4 + DB_FIELD_LEN {
    return None;
  }
  let (engine, db_id) = read_db_field(tail, 12)?;
  Some(BillKeyPart {
    org_id: read_u64(tail, 0)?,
    month: read_u32(tail, 8)?,
    engine,
    db_id,
  })
}

#[inline]
pub fn payment_prefix(org_id: u64, month: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_PAYMENT, 8 + 4);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out
}

#[inline]
pub fn payment_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_PAYMENT, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn payment_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ADMIN_PAYMENT, 0)
}

#[inline]
pub fn payment_key(org_id: u64, month: u32, transaction: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_PAYMENT, 8 + 4 + transaction.len());
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out.extend_from_slice(transaction.as_bytes());
  out
}

#[inline]
pub fn parse_payment_key(key: &[u8]) -> Option<(u64, u32, &str)> {
  let tail = strip_table_prefix(key, SYS_ADMIN_PAYMENT)?;
  if tail.len() <= 12 {
    return None;
  }
  let tx = from_utf8(tail.get(12..)?).ok()?;
  Some((read_u64(tail, 0)?, read_u32(tail, 8)?, tx))
}
