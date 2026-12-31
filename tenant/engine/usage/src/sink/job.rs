//! R03 `usage_delta` (`6`) and `usage_meta_delta` (`23`) row encoding for sorted blind puts.

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_spi_type::EngineId;
use ihash::{HashMap, HashSet};

use super::{UnifiedUsageBatch, UsageBucketKey};
use crate::{
  Result,
  bucket::{UsageRow, UsageTarget, delta_to_usage_row, meta_delta_to_row},
  key::{
    SUBJECT_DB, SUBJECT_USER, encode_usage_delta_row, encode_usage_meta_delta_row,
    usage_meta_delta_key, usage_writer_key,
  },
  meta::LocalMetaUsageKey,
};

pub(super) fn build_rows(
  target: UsageTarget,
  node_id: u64,
  boot_epoch: u64,
  batch: &UnifiedUsageBatch,
  dirty_li: &[(UsageBucketKey, RawUsageDelta)],
  meta_dirty_li: &[(LocalMetaUsageKey, MetaUsageDelta)],
) -> Result<Vec<UsageRow>> {
  let engine_id = match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  };

  // The PG Infra collector is shared. Valkey listeners flush independently.
  let writer_epoch = if engine_id == EngineId::VALKEY {
    boot_epoch
  } else {
    0
  };
  let mut db_folded: HashMap<(u64, u64, u64), RawUsageDelta> = HashMap::default();
  let mut user_folded: HashMap<(u64, u64, u64), RawUsageDelta> = HashMap::default();

  // A cancelled delta stays dirty (to clear the persisted value), but no
  // longer contributes to the live bucket count.
  let mut live = 0;
  let mut hours = HashSet::default();
  for &((org, db, user, hour), delta) in dirty_li {
    live += usize::from(!delta.is_zero());
    hours.insert(hour);
    db_folded
      .entry((org.get(), db.get(), hour))
      .or_default()
      .add(delta);
    if user.get() != 0 {
      user_folded
        .entry((org.get(), user.get(), hour))
        .or_default()
        .add(delta);
    }
  }

  if live < batch.len() {
    batch.visit_clean(hours, |(org, db, user, hour), delta| {
      if let Some(total) = db_folded.get_mut(&(org.get(), db.get(), hour)) {
        total.add(delta);
      }
      if let Some(total) = user_folded.get_mut(&(org.get(), user.get(), hour)) {
        total.add(delta);
      }
    });
  }

  let mut row_li = Vec::with_capacity(
    db_folded
      .len()
      .saturating_add(user_folded.len())
      .saturating_add(meta_dirty_li.len()),
  );

  for ((tenant_id, db_id, hour), delta) in db_folded {
    let key = usage_writer_key(
      tenant_id,
      SUBJECT_DB,
      db_id,
      engine_id.get(),
      hour,
      writer_epoch,
    );
    let mut row = delta_to_usage_row(tenant_id, SUBJECT_DB, db_id, engine_id, hour, delta);
    row.writer_epoch = writer_epoch;
    let value = encode_usage_delta_row(&row)?;
    row_li.push(UsageRow { target, key, value });
  }

  for ((tenant_id, user_id, hour), delta) in user_folded {
    let key = usage_writer_key(
      tenant_id,
      SUBJECT_USER,
      user_id,
      engine_id.get(),
      hour,
      writer_epoch,
    );
    let mut row = delta_to_usage_row(tenant_id, SUBJECT_USER, user_id, engine_id, hour, delta);
    row.writer_epoch = writer_epoch;
    let value = encode_usage_delta_row(&row)?;
    row_li.push(UsageRow { target, key, value });
  }

  for &((org, db, hour), delta) in meta_dirty_li {
    let key = usage_meta_delta_key(org.get(), db.get(), node_id, boot_epoch, hour);
    let row = meta_delta_to_row(org.get(), db.get(), node_id, boot_epoch, hour, delta);
    let value = encode_usage_meta_delta_row(&row)?;
    row_li.push(UsageRow { target, key, value });
  }

  row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
  Ok(row_li)
}
