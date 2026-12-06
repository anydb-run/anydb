//! Coordination lease, accounting, allocation and replication keys.
//!
//! These tables sit outside the CDC metadata window because they change on
//! heartbeats, status updates or counter ticks and must never clear the per-core
//! metadata cache.

use super::*;

/// Key of one cluster-wide compute node lease.
pub fn node_lease_key(node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_NODE_LEASE, ID_LEN);
  push_u64(&mut out, node_id);
  out
}

/// Prefix covering every compute node lease.
pub fn node_lease_prefix() -> Vec<u8> {
  table_prefix(SYS_NODE_LEASE)
}

/// Key of the online DDL scheduler lease of one database.
pub fn ddl_lease_key(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_DDL_LEASE, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one online DDL shard lease: `SYS_DDL_LEASE('l', shard)`.
pub fn ddl_shard_lease_key(shard: u16) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_DDL_LEASE, 1 + 2);
  out.push(DDL_SHARD_LEASE_TAG);
  out.extend_from_slice(&shard.to_be_bytes());
  out
}

/// Key of one advisory lock lease.
pub fn advisory_lock_key(tenant_id: u64, db_id: u64, lock_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, lock_id);
  out
}

/// Prefix covering every advisory lock of one database.
pub fn advisory_lock_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one inbound replication subscription lease.
pub fn sub_lease_key(tenant_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SUB_LEASE, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, slot_id);
  out
}

/// Key of one cross-node cancel signal.
pub fn cancel_signal_key(tenant_id: u64, db_id: u64, pid: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CANCEL_SIGNAL, ID_LEN * 2 + 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u32(&mut out, pid);
  out
}

/// Key of one per-keyspace GC coordinator lease.
pub fn gc_lease_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LEASE_ROW_TAG);
  push_u32(&mut out, keyspace_id);
  out
}

/// Key of one node's current billing counters.
pub fn usage_current_key(tenant_id: u64, db_id: u64, node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_USAGE_CURRENT, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, node_id);
  out
}

/// Key of one node's hourly bucket, where `bucket_hour` is Unix epoch hours.
pub fn usage_bucket_key(tenant_id: u64, db_id: u64, bucket_hour: u64, node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_USAGE_BUCKET, ID_LEN * 4);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, bucket_hour);
  push_u64(&mut out, node_id);
  out
}

/// Key of one node's usage compaction lease.
pub fn usage_lease_key(tenant_id: u64, db_id: u64, node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_USAGE_LEASE, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, node_id);
  out
}

/// Key of one auto-increment window: `SYS_AUTOID(tenant, db, seq)`.
///
/// The three identifiers are fixed-width big-endian, so a tenant scan and a
/// `(tenant, database)` scan are plain prefix ranges.
pub fn autoid_key(tenant_id: u64, db_id: u64, seq_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 3 * ID_LEN);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, seq_id);
  out
}

/// Prefix covering every auto-increment window of one tenant.
pub fn autoid_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, ID_LEN);
  push_u64(&mut out, tenant_id);
  out
}

/// Exclusive end of the auto-increment windows of one tenant.
///
/// The last tenant falls back to the nine-byte prefix of the next reserved
/// table, so the range never touches an adjacent table's index keys.
pub fn autoid_tenant_end(tenant_id: u64) -> Vec<u8> {
  match tenant_id.checked_add(1) {
    Some(next) => autoid_tenant_prefix(next),
    None => table_boundary(SYS_AUTOID + 1),
  }
}

/// Prefix of every replication slot of one database.
pub fn repl_slot_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_REPL_SLOT, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one replication slot.
pub fn repl_slot_key(tenant_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = repl_slot_prefix(tenant_id, db_id);
  out.reserve(ID_LEN);
  push_u64(&mut out, slot_id);
  out
}

/// Prefix of every exported replication snapshot of one database.
pub fn repl_snapshot_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_REPL_SNAPSHOT, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one exported replication snapshot.
pub fn repl_snapshot_key(tenant_id: u64, db_id: u64, snapshot_id: u64) -> Vec<u8> {
  let mut out = repl_snapshot_prefix(tenant_id, db_id);
  out.reserve(ID_LEN);
  push_u64(&mut out, snapshot_id);
  out
}

/// Prefix covering every durable GC task.
pub fn gc_task_prefix() -> Vec<u8> {
  table_prefix(SYS_GC_TASK)
}

/// Prefix covering every durable GC task owned by `tenant_id`.
pub fn gc_task_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, ID_LEN);
  push_u64(&mut out, tenant_id);
  out
}

/// Key of one durable GC task: `SYS_GC_TASK(tenant_id, task_id)`.
pub fn gc_task_key(tenant_id: u64, task_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, task_id);
  out
}
