//! Coordination lease, allocation and replication keys.
//!
//! These tables sit outside the CDC metadata window because they change on
//! heartbeats, status updates or counter ticks and must never clear the per-core
//! metadata cache.

use super::*;
use crate::lease::{AdvisoryKind, AdvisoryLockId};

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

/// Key of one online DDL shard lease: `SYS_DDL_LEASE('l', shard)`.
pub fn ddl_shard_lease_key(shard: u16) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_DDL_LEASE, 1 + 2);
  out.push(DDL_SHARD_LEASE_TAG);
  out.extend_from_slice(&shard.to_be_bytes());
  out
}

/// Key of one advisory lock lease.
///
/// The key space discriminant sits between the database and the raw key, so a
/// one-argument `bigint` key and a two-argument `(int4, int4)` key with the same
/// 64-bit encoding still address distinct rows.
pub fn advisory_lock_key(tenant_id: u64, db_id: u64, id: AdvisoryLockId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 3 + 1);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out.push(id.kind.as_u8());
  push_u64(&mut out, id.value);
  out
}

/// Prefix covering every advisory lock of one database.
pub fn advisory_lock_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every advisory lock in the cluster.
pub fn advisory_lock_table_prefix() -> Vec<u8> {
  table_prefix(SYS_ADVISORY_LOCK)
}

/// Parses one advisory lock key into `(tenant, database, identity)`.
pub fn parse_advisory_lock_key(key: &[u8]) -> Option<(u64, u64, AdvisoryLockId)> {
  let raw = strip_table_prefix(key, SYS_ADVISORY_LOCK)?;
  if raw.len() != ID_LEN * 3 + 1 {
    return None;
  }
  let tenant_id = read_u64(raw.get(..8)?)?;
  let db_id = read_u64(raw.get(8..16)?)?;
  let kind = AdvisoryKind::from_repr(*raw.get(16)?)?;
  let value = read_u64(raw.get(17..25)?)?;
  Some((tenant_id, db_id, AdvisoryLockId::new(kind, value)))
}

/// Key of one inbound replication subscription lease.
pub fn sub_lease_key(tenant_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SUB_LEASE, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, slot_id);
  out
}

/// Key of one cross-node cancel signal addressed to an owning node.
///
/// The target node is part of the key, so an unauthenticated wire `CancelRequest`
/// or a cross-node `CLIENT KILL` writes straight to the owning node's prefix
/// without any tenant or database lookup. Each node subscribes solely to its own
/// prefix, so a signal can never wake another node.
pub fn cancel_signal_key(target_node_id: u64, pid: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CANCEL_SIGNAL, ID_LEN + 4);
  push_u64(&mut out, target_node_id);
  push_u32(&mut out, pid);
  out
}

/// Prefix covering every cancel signal addressed to `target_node_id`.
pub fn cancel_signal_prefix(target_node_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CANCEL_SIGNAL, ID_LEN);
  push_u64(&mut out, target_node_id);
  out
}

/// Parses one cancel signal key into `(target_node_id, pid)`.
pub fn parse_cancel_signal_key(key: &[u8]) -> Option<(u64, u32)> {
  let raw = strip_table_prefix(key, SYS_CANCEL_SIGNAL)?;
  if raw.len() != ID_LEN + 4 {
    return None;
  }
  Some((
    read_u64(raw.get(..8)?)?,
    u32::from_be_bytes(raw.get(8..12)?.try_into().ok()?),
  ))
}

/// Key of one per-keyspace GC coordinator lease.
pub fn gc_lease_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LEASE_ROW_TAG);
  push_u32(&mut out, keyspace_id);
  out
}

/// Key of one materialized-view refresh lease.
///
/// The layout mirrors the partition crate's original
/// `b't' || encode_i64(SYS_IVM_LEASE) || b"_r" || tenant || database || view`
/// so persisted rows stay addressable from the catalog alone.
pub fn ivm_lease_key(tenant_id: u64, db_id: u64, view_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_IVM_LEASE, ID_LEN * 3);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, view_id);
  out
}

/// Domain byte reserved for user table column and SQL sequence rows in `SYS_AUTOID`.
pub const AUTOID_KIND_COLUMN: u8 = 0;

/// Key of one auto-increment window:
/// `SYS_AUTOID(tenant, db, kind, object_id, sub_id)`.
///
/// The five components are fixed-width big-endian, so tenant, database, domain
/// kind and object prefix scans stay exact with full 64-bit object identifiers.
pub fn autoid_key(tenant_id: u64, db_id: u64, kind: u8, object_id: u64, sub_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 4 * ID_LEN + 1);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out.push(kind);
  push_u64(&mut out, object_id);
  push_u64(&mut out, sub_id);
  out
}

/// Prefix covering every sub-sequence of `(tenant, db, kind, object_id)`.
pub fn autoid_object_prefix(tenant_id: u64, db_id: u64, kind: u8, object_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 3 * ID_LEN + 1);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out.push(kind);
  push_u64(&mut out, object_id);
  out
}

/// Strict exclusive successor of `(tenant, db, kind, object_id)` in `SYS_AUTOID`.
///
/// When `object_id == u64::MAX`, it advances `kind` inside the same database,
/// never crossing into another domain, database or tenant.
pub fn autoid_object_end(tenant_id: u64, db_id: u64, kind: u8, object_id: u64) -> Vec<u8> {
  if let Some(next_obj) = object_id.checked_add(1) {
    return autoid_object_prefix(tenant_id, db_id, kind, next_obj);
  }
  if let Some(next_kind) = kind.checked_add(1) {
    let mut out = table_prefix_with(SYS_AUTOID, 2 * ID_LEN + 1);
    push_u64(&mut out, tenant_id);
    push_u64(&mut out, db_id);
    out.push(next_kind);
    return out;
  }
  autoid_db_end(tenant_id, db_id)
}

/// First `SYS_AUTOID` key of one logical table's column sequences.
pub fn autoid_table_prefix(tenant_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  autoid_object_prefix(tenant_id, db_id, AUTOID_KIND_COLUMN, table_id)
}

/// Exclusive end of one logical table's column sequences.
///
/// Uses the strict successor of `(tenant_id, db_id, AUTOID_KIND_COLUMN, table_id)`,
/// so even `table_id == u64::MAX` stops before any non-column domain and never
/// spills into system sequences or adjacent databases.
pub fn autoid_table_end(tenant_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  autoid_object_end(tenant_id, db_id, AUTOID_KIND_COLUMN, table_id)
}

/// Prefix covering every auto-increment window of one `(tenant, database)` pair.
pub fn autoid_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 2 * ID_LEN);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Exclusive end of one `(tenant, database)` pair in `SYS_AUTOID`.
pub fn autoid_db_end(tenant_id: u64, db_id: u64) -> Vec<u8> {
  match db_id.checked_add(1) {
    Some(next) => autoid_db_prefix(tenant_id, next),
    None => autoid_tenant_end(tenant_id),
  }
}

/// Decoded five-tuple identity of one `SYS_AUTOID` watermark row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoIdRowKey {
  /// Tenant owning the sequence.
  pub tenant_id: u64,
  /// Database owning the sequence.
  pub db_id: u64,
  /// Auto-id domain tag.
  pub kind: u8,
  /// Primary 64-bit object identifier inside the domain.
  pub object_id: u64,
  /// Sub-object identifier inside the object.
  pub sub_id: u64,
}

/// Splits one `SYS_AUTOID` row key into its five-tuple components.
pub fn parse_autoid_key(key: &[u8]) -> Option<AutoIdRowKey> {
  let tail = strip_table_prefix(key, SYS_AUTOID)?;
  if tail.len() != 4 * ID_LEN + 1 {
    return None;
  }
  let (tenant, rest) = tail.split_first_chunk::<ID_LEN>()?;
  let (db, rest) = rest.split_first_chunk::<ID_LEN>()?;
  let (&kind, rest) = rest.split_first()?;
  let (object_id, rest) = rest.split_first_chunk::<ID_LEN>()?;
  let (sub_id, _) = rest.split_first_chunk::<ID_LEN>()?;
  Some(AutoIdRowKey {
    tenant_id: u64::from_be_bytes(*tenant),
    db_id: u64::from_be_bytes(*db),
    kind,
    object_id: u64::from_be_bytes(*object_id),
    sub_id: u64::from_be_bytes(*sub_id),
  })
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

/// Prefix covering every pending HNSW intent of one database.
pub fn hnsw_intent_db_prefix(tenant_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_HNSW_INTENT, ID_LEN * 2);
  push_u64(&mut out, tenant_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one HNSW intent: `SYS_HNSW_INTENT(tenant, db, start_ts, seq)`.
///
/// The transaction start timestamp keeps intents of concurrent commits apart,
/// and the sequence number orders the mutations of one commit.
pub fn hnsw_intent_key(tenant_id: u64, db_id: u64, start_ts: u64, seq: u64) -> Vec<u8> {
  let mut out = hnsw_intent_db_prefix(tenant_id, db_id);
  out.reserve(ID_LEN * 2);
  push_u64(&mut out, start_ts);
  push_u64(&mut out, seq);
  out
}
