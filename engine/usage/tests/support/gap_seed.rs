//! Raw storage-gap row seeding for read and retention tests.

use anydb_base::{TimeoutBudget, UserId};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{KvClient, MutationEntry};
use anydb_tuple::push_record_prefix;
use anydb_usage::{SYS_USAGE_STORAGE_GAP, UsageOwner};

use super::clock_client::ClockClient;

/// Logical key of one raw storage-gap row.
pub fn gap_row_key(owner: UsageOwner, hour: u64) -> Vec<u8> {
  let mut key = Vec::new();
  push_record_prefix(&mut key, SYS_USAGE_STORAGE_GAP);
  key.extend_from_slice(&owner.org_id.get().to_be_bytes());
  key.push(owner.engine as u8);
  key.extend_from_slice(&owner.db_id.get().to_be_bytes());
  key.extend_from_slice(&owner.user_id.map_or(0, UserId::get).to_be_bytes());
  key.extend_from_slice(&hour.to_be_bytes());
  key
}

/// Writes one raw storage-gap row, bypassing the live writer hour floor.
pub async fn put_gap_row(client: &ClockClient, owner: UsageOwner, hour: u64, bits: u8) {
  let key = gap_row_key(owner, hour);
  let ts = client.tso().await.expect("gap seed tso");
  commit_mutation_li_at(
    client,
    ts,
    vec![MutationEntry::put(key.as_slice(), &[bits])],
    key.as_slice(),
    TimeoutBudget::empty(),
    "test_gap_seed",
  )
  .await
  .expect("seed gap row");
}
