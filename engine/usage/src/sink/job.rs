//! Usage row encoding for collector flushes.

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_tuple::KeyBuf;

use super::UsageBucketKey;
use crate::{
  bucket::{UsageRow, UsageTarget, encode_meta_delta, encode_raw_delta},
  key::{MetaUsageKey, RawUsageKey, meta_ledger_key, raw_hourly_key},
  meta::LocalMetaUsageKey,
};

pub(super) fn build_rows(
  target: UsageTarget,
  node_id: u64,
  boot_epoch: u64,
  dirty_li: &[(UsageBucketKey, RawUsageDelta)],
  meta_dirty_li: &[(LocalMetaUsageKey, MetaUsageDelta)],
) -> Vec<UsageRow> {
  let mut row_li = Vec::with_capacity(dirty_li.len().saturating_add(meta_dirty_li.len()));
  for &((org, db, user, hour), delta) in dirty_li {
    let key = raw_hourly_key(&RawUsageKey {
      hour,
      org_id: org.get(),
      db_id: db.get(),
      user_id: user.get(),
      node_id,
      boot_epoch,
    });
    let encoded = encode_raw_delta(delta);
    row_li.push(UsageRow {
      target,
      key,
      value: KeyBuf::from_vec(encoded.to_vec()),
    });
  }
  for &((org, db, hour), delta) in meta_dirty_li {
    let key = meta_ledger_key(&MetaUsageKey {
      hour,
      org_id: org.get(),
      db_id: db.get(),
      node_id,
      boot_epoch,
    });
    let encoded = encode_meta_delta(delta);
    row_li.push(UsageRow {
      target,
      key,
      value: KeyBuf::from_vec(encoded.to_vec()),
    });
  }
  row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
  row_li
}
