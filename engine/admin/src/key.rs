//! Reserved `<prefix>_sys` admin table IDs and byte-ordered key codecs.
//!
//! Every row uses `b't' || encode_i64(table_id) || b"_r"` in `[208, 216)` inside
//! `ZONE_USAGE` (`[192, 256)`), sitting well above `META_STREAM_END` so admin
//! writes never trigger metadata CDC invalidations and never collide with any
//! business engine keyspace.

use core::str::from_utf8;

use anydb_base::{KeyBound, KeyRange, PrefixRange};
use anydb_catalog::{SystemZone, in_zone, table_prefix_with};
use anydb_tuple::PREFIX_LEN;

/// CPU group definition table: `group_id (u32 BE) -> cpu_ms (u32 BE)`.
pub const SYS_ADMIN_GROUP: i64 = 208;
/// Organization CPU group grant table: `(org_id u64 BE, group_id u32 BE) -> 1B`.
pub const SYS_ADMIN_GROUP_ORG: i64 = 209;
/// User CPU group selection table: `(org_id u64 BE, user_id u64 BE, group_id u32 BE) -> 1B`.
pub const SYS_ADMIN_GROUP_USER: i64 = 210;
/// Frozen management account table: `(org_id u64 BE, login UTF-8) -> 1B`.
///
/// Every freeze, unfreeze and membership lookup addresses one exact
/// `(org_id, login)` key; only paged listings scan the table prefix.
pub const SYS_ADMIN_ACCOUNT_FROZEN: i64 = 211;
/// Published monthly usage table:
/// - `b'm' || org_id (8B) || month (4B) || field` -> manifest JSON;
/// - `b'u' || org_id (8B) || month (4B) || user_id (8B) || field` -> detail JSON.
pub const SYS_ADMIN_USAGE_PUB: i64 = 212;
/// Published monthly bill table: `org_id (8B) || month (4B) || field -> bill JSON`.
pub const SYS_ADMIN_BILL: i64 = 213;
/// Published monthly payment table: `org_id (8B) || month (4B) || tx_id -> payment JSON`.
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

const TAG_USAGE_MANIFEST: u8 = b'm';
const TAG_USAGE_DETAIL: u8 = b'u';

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
  if key.len() != PREFIX_LEN + 4 {
    return None;
  }
  let buf: [u8; 4] = key[PREFIX_LEN..].try_into().ok()?;
  Some(u32::from_be_bytes(buf))
}

#[inline]
pub fn group_org_key(org_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 8 + 4);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_ORG, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn group_org_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ADMIN_GROUP_ORG, 0)
}

#[inline]
pub fn parse_group_org_key(key: &[u8]) -> Option<(u64, u32)> {
  if key.len() != PREFIX_LEN + 12 {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + 8].try_into().ok()?;
  let grp_buf: [u8; 4] = key[PREFIX_LEN + 8..].try_into().ok()?;
  Some((u64::from_be_bytes(org_buf), u32::from_be_bytes(grp_buf)))
}

#[inline]
pub fn group_user_key(org_id: u64, user_id: u64, group_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 8 + 8 + 4);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out.extend_from_slice(&group_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_prefix(org_id: u64, user_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 8 + 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_GROUP_USER, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn group_user_all_prefix() -> Vec<u8> {
  table_prefix_with(SYS_ADMIN_GROUP_USER, 0)
}

/// Decoded `(org, user, group)` primary key fields.
pub type GroupUserKey = (u64, u64, u32);

#[inline]
pub fn parse_group_user_key(key: &[u8]) -> Option<GroupUserKey> {
  if key.len() != PREFIX_LEN + 20 {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + 8].try_into().ok()?;
  let uid_buf: [u8; 8] = key[PREFIX_LEN + 8..PREFIX_LEN + 16].try_into().ok()?;
  let grp_buf: [u8; 4] = key[PREFIX_LEN + 16..].try_into().ok()?;
  Some((
    u64::from_be_bytes(org_buf),
    u64::from_be_bytes(uid_buf),
    u32::from_be_bytes(grp_buf),
  ))
}

#[inline]
pub fn org_weight_key(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_ORG_WEIGHT, 8);
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

#[inline]
pub fn parse_org_weight_key(key: &[u8]) -> Option<u64> {
  if key.len() != PREFIX_LEN + 8 {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..].try_into().ok()?;
  Some(u64::from_be_bytes(org_buf))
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
  if key.len() <= PREFIX_LEN + 8 {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + 8].try_into().ok()?;
  let org_id = u64::from_be_bytes(org_buf);
  let login = from_utf8(&key[PREFIX_LEN + 8..]).ok()?;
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
pub fn usage_manifest_key(org_id: u64, month: u32, field: &[u8]) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8 + 4 + field.len());
  out.push(TAG_USAGE_MANIFEST);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out.extend_from_slice(field);
  out
}

pub struct UsageManifestKeyPart<'a> {
  pub org_id: u64,
  pub month: u32,
  pub field: &'a [u8],
}

#[inline]
pub fn parse_usage_manifest_key(key: &[u8]) -> Option<UsageManifestKeyPart<'_>> {
  if key.len() <= PREFIX_LEN + 13 || key[PREFIX_LEN] != TAG_USAGE_MANIFEST {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN + 1..PREFIX_LEN + 9].try_into().ok()?;
  let month_buf: [u8; 4] = key[PREFIX_LEN + 9..PREFIX_LEN + 13].try_into().ok()?;
  Some(UsageManifestKeyPart {
    org_id: u64::from_be_bytes(org_buf),
    month: u32::from_be_bytes(month_buf),
    field: &key[PREFIX_LEN + 13..],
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
pub fn usage_detail_key(org_id: u64, month: u32, user_id: u64, field: &[u8]) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_USAGE_PUB, 1 + 8 + 4 + 8 + field.len());
  out.push(TAG_USAGE_DETAIL);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out.extend_from_slice(field);
  out
}

pub struct UsageDetailKeyPart<'a> {
  pub org_id: u64,
  pub month: u32,
  pub user_id: u64,
  pub field: &'a [u8],
}

#[inline]
pub fn parse_usage_detail_key(key: &[u8]) -> Option<UsageDetailKeyPart<'_>> {
  if key.len() <= PREFIX_LEN + 21 || key[PREFIX_LEN] != TAG_USAGE_DETAIL {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN + 1..PREFIX_LEN + 9].try_into().ok()?;
  let month_buf: [u8; 4] = key[PREFIX_LEN + 9..PREFIX_LEN + 13].try_into().ok()?;
  let uid_buf: [u8; 8] = key[PREFIX_LEN + 13..PREFIX_LEN + 21].try_into().ok()?;
  Some(UsageDetailKeyPart {
    org_id: u64::from_be_bytes(org_buf),
    month: u32::from_be_bytes(month_buf),
    user_id: u64::from_be_bytes(uid_buf),
    field: &key[PREFIX_LEN + 21..],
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
pub fn bill_key(org_id: u64, month: u32, field: &[u8]) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADMIN_BILL, 8 + 4 + field.len());
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out.extend_from_slice(field);
  out
}

pub struct BillKeyPart<'a> {
  pub org_id: u64,
  pub month: u32,
  pub field: &'a [u8],
}

#[inline]
pub fn parse_bill_key(key: &[u8]) -> Option<BillKeyPart<'_>> {
  if key.len() <= PREFIX_LEN + 12 {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + 8].try_into().ok()?;
  let month_buf: [u8; 4] = key[PREFIX_LEN + 8..PREFIX_LEN + 12].try_into().ok()?;
  Some(BillKeyPart {
    org_id: u64::from_be_bytes(org_buf),
    month: u32::from_be_bytes(month_buf),
    field: &key[PREFIX_LEN + 12..],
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
  if key.len() <= PREFIX_LEN + 12 {
    return None;
  }
  let org_buf: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + 8].try_into().ok()?;
  let month_buf: [u8; 4] = key[PREFIX_LEN + 8..PREFIX_LEN + 12].try_into().ok()?;
  let tx = from_utf8(&key[PREFIX_LEN + 12..]).ok()?;
  Some((
    u64::from_be_bytes(org_buf),
    u32::from_be_bytes(month_buf),
    tx,
  ))
}
