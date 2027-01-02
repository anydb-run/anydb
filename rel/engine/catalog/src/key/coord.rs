//! Coordination lease, allocation and replication keys.
//!
//! These tables sit outside the CDC metadata window because they change on
//! heartbeats, status updates or counter ticks and must never clear the per-core
//! metadata cache.

use anydb_base::LeaseOwnerId;

use super::*;
use crate::{
  TableLockHolderId, TableLockScope, lease::AdvisoryLockId, table_lock::TABLE_LOCK_MODE_CNT,
};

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
pub fn advisory_lock_key(org_id: u64, db_id: u64, id: AdvisoryLockId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 3 + 1);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out.push(id.kind.as_u8());
  push_u64(&mut out, id.value);
  out
}

/// Key of one bijective UTF-8 named advisory lock guard row under [`crate::AdvisoryKind::Named`].
///
/// Uses the orthogonal `AdvisoryKind::Named = 2` discriminant followed by the exact
/// UTF-8 name bytes, eliminating `hash64` collisions against numeric or other named locks.
pub fn advisory_named_lock_key(org_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2 + 1 + name.len());
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out.push(crate::AdvisoryKind::Named.as_u8());
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every advisory lock of one database.
pub fn advisory_lock_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Prefix covering every advisory lock in the cluster.
pub fn advisory_lock_table_prefix() -> Vec<u8> {
  table_prefix(SYS_ADVISORY_LOCK)
}

/// Key of one inbound replication subscription lease.
pub fn sub_lease_key(org_id: u64, db_id: u64, slot_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_SUB_LEASE, ID_LEN * 3);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, slot_id);
  out
}

/// Key of one cross-node cancel signal addressed to an owning node.
///
/// The target node is part of the key, so an unauthenticated wire `CancelRequest`
/// or a cross-node `CLIENT KILL` writes straight to the owning node's prefix
/// without any org or database lookup. Each node subscribes solely to its own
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
/// `b't' || encode_i64(SYS_IVM_LEASE) || b"_r" || org || database || view`
/// so persisted rows stay addressable from the catalog alone.
pub fn ivm_lease_key(org_id: u64, db_id: u64, view_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_IVM_LEASE, ID_LEN * 3);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  push_u64(&mut out, view_id);
  out
}

/// Domain byte reserved for user table column and SQL sequence rows in `SYS_AUTOID`.
pub const AUTOID_KIND_COLUMN: u8 = 0;
/// Domain byte reserved for per-database durable write transaction-id watermarks in `SYS_AUTOID`.
pub const AUTOID_KIND_TXID: u8 = 250;

/// Key of one database's durable write transaction-id watermark:
/// `SYS_AUTOID(org, db, AUTOID_KIND_TXID, 0, 0)`.
///
/// Sharing `SYS_AUTOID` keeps the frozen system-table layout unchanged while
/// placing the row under [`autoid_db_prefix`] so dropping a database or org
/// cleans it up automatically.
pub fn txid_watermark_key(org_id: u64, db_id: u64) -> Vec<u8> {
  autoid_key(org_id, db_id, AUTOID_KIND_TXID, 0, 0)
}

/// Key of one auto-increment window:
/// `SYS_AUTOID(org, db, kind, object_id, sub_id)`.
///
/// The five components are fixed-width big-endian, so org, database, domain
/// kind and object prefix scans stay exact with full 64-bit object identifiers.
pub fn autoid_key(org_id: u64, db_id: u64, kind: u8, object_id: u64, sub_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 4 * ID_LEN + 1);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out.push(kind);
  push_u64(&mut out, object_id);
  push_u64(&mut out, sub_id);
  out
}

/// Prefix covering every sub-sequence of `(org, db, kind, object_id)`.
pub fn autoid_object_prefix(org_id: u64, db_id: u64, kind: u8, object_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 3 * ID_LEN + 1);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out.push(kind);
  push_u64(&mut out, object_id);
  out
}

/// Strict exclusive successor of `(org, db, kind, object_id)` in `SYS_AUTOID`.
///
/// When `object_id == u64::MAX`, it advances `kind` inside the same database,
/// never crossing into another domain, database or org.
pub fn autoid_object_end(org_id: u64, db_id: u64, kind: u8, object_id: u64) -> Vec<u8> {
  if let Some(next_obj) = object_id.checked_add(1) {
    return autoid_object_prefix(org_id, db_id, kind, next_obj);
  }
  if let Some(next_kind) = kind.checked_add(1) {
    let mut out = table_prefix_with(SYS_AUTOID, 2 * ID_LEN + 1);
    push_u64(&mut out, org_id);
    push_u64(&mut out, db_id);
    out.push(next_kind);
    return out;
  }
  autoid_db_end(org_id, db_id)
}

/// First `SYS_AUTOID` key of one logical table's column sequences.
pub fn autoid_table_prefix(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  autoid_object_prefix(org_id, db_id, AUTOID_KIND_COLUMN, table_id)
}

/// Exclusive end of one logical table's column sequences.
///
/// Uses the strict successor of `(org_id, db_id, AUTOID_KIND_COLUMN, table_id)`,
/// so even `table_id == u64::MAX` stops before any non-column domain and never
/// spills into system sequences or adjacent databases.
pub fn autoid_table_end(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  autoid_object_end(org_id, db_id, AUTOID_KIND_COLUMN, table_id)
}

/// Prefix covering every auto-increment window of one `(org, database)` pair.
pub fn autoid_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, 2 * ID_LEN);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Exclusive end of one `(org, database)` pair in `SYS_AUTOID`.
pub fn autoid_db_end(org_id: u64, db_id: u64) -> Vec<u8> {
  match db_id.checked_add(1) {
    Some(next) => autoid_db_prefix(org_id, next),
    None => autoid_org_end(org_id),
  }
}

/// Decoded five-tuple identity of one `SYS_AUTOID` watermark row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoIdRowKey {
  /// Org owning the sequence.
  pub org_id: u64,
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
  let (org, rest) = tail.split_first_chunk::<ID_LEN>()?;
  let (db, rest) = rest.split_first_chunk::<ID_LEN>()?;
  let (&kind, rest) = rest.split_first()?;
  let (object_id, rest) = rest.split_first_chunk::<ID_LEN>()?;
  let (sub_id, _) = rest.split_first_chunk::<ID_LEN>()?;
  Some(AutoIdRowKey {
    org_id: u64::from_be_bytes(*org),
    db_id: u64::from_be_bytes(*db),
    kind,
    object_id: u64::from_be_bytes(*object_id),
    sub_id: u64::from_be_bytes(*sub_id),
  })
}

/// Prefix covering every auto-increment window of one org.
pub fn autoid_org_prefix(org_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_AUTOID, ID_LEN);
  push_u64(&mut out, org_id);
  out
}

/// Exclusive end of the auto-increment windows of one org.
///
/// The last org falls back to the nine-byte prefix of the next reserved
/// table, so the range never touches an adjacent table's index keys.
pub fn autoid_org_end(org_id: u64) -> Vec<u8> {
  match org_id.checked_add(1) {
    Some(next) => autoid_org_prefix(next),
    None => table_boundary(SYS_AUTOID + 1),
  }
}

/// Maximum byte length of a replication slot or snapshot name.
pub const REPL_NAME_MAX_LEN: usize = 63;

/// Prefix of every replication slot of one database.
pub fn repl_slot_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_REPL_SLOT, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one replication slot: `SYS_REPL_SLOT(org, db, name)`.
///
/// The complete name is stored verbatim after the fixed prefix, so distinct
/// legal names never share a row and the key decodes back to the exact name.
pub fn repl_slot_key(org_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  let mut out = repl_slot_prefix(org_id, db_id);
  out.reserve(name.len());
  out.extend_from_slice(name.as_bytes());
  out
}

/// Parses one replication slot key into `(org, database, name)`.
pub fn parse_repl_slot_key(key: &[u8]) -> Option<(u64, u64, &str)> {
  parse_repl_name_key(key, SYS_REPL_SLOT)
}

/// Prefix of every exported replication snapshot of one database.
pub fn repl_snapshot_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_REPL_SNAPSHOT, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one exported replication snapshot: `SYS_REPL_SNAPSHOT(org, db, name)`.
///
/// Like the slot key, the full snapshot name is stored verbatim so the mapping
/// from a legal name to its row is injective and reversible.
pub fn repl_snapshot_key(org_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  let mut out = repl_snapshot_prefix(org_id, db_id);
  out.reserve(name.len());
  out.extend_from_slice(name.as_bytes());
  out
}

/// Parses one exported snapshot key into `(org, database, name)`.
pub fn parse_repl_snapshot_key(key: &[u8]) -> Option<(u64, u64, &str)> {
  parse_repl_name_key(key, SYS_REPL_SNAPSHOT)
}

/// Parses `(org, database, name)` shared by the replication tables.
///
/// Rejects another table prefix, a missing or overlong name, and any tail that
/// is not valid UTF-8.
fn parse_repl_name_key(key: &[u8], table_id: i64) -> Option<(u64, u64, &str)> {
  let raw = strip_table_prefix(key, table_id)?;
  let head_len = ID_LEN * 2;
  if raw.len() <= head_len || raw.len() > head_len + REPL_NAME_MAX_LEN {
    return None;
  }
  let org_id = read_u64(raw.get(..ID_LEN)?)?;
  let db_id = read_u64(raw.get(ID_LEN..head_len)?)?;
  let name = str::from_utf8(raw.get(head_len..)?).ok()?;
  Some((org_id, db_id, name))
}

/// Tag of a quarantined `SYS_GC_TASK` row.
const GC_TASK_QUARANTINE_TAG: u8 = b'q';
/// Tag of a finalised `SYS_GC_TASK` row sorted by keyspace and drop time.
const GC_TASK_FINAL_TAG: u8 = b'f';
/// Tag of an unfinalised `SYS_GC_TASK` row.
const GC_TASK_OPEN_TAG: u8 = b'o';
/// Tag of the marker proving that a task row was finalised.
const GC_TASK_DONE_TAG: u8 = b'd';
/// Width of the keyspace field shared by every GC task key.
const GC_TASK_KEYSPACE_LEN: usize = 4;
/// Width of the variable field count of a GC task key.
const GC_TASK_TAGGED_LEN: usize = 1 + GC_TASK_KEYSPACE_LEN;

/// Prefix covering every durable GC task.
pub fn gc_task_prefix() -> Vec<u8> {
  table_prefix(SYS_GC_TASK)
}

/// Builds one GC task namespace prefix without a keyspace suffix.
fn gc_task_tag_prefix(tag: u8) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, 1);
  out.push(tag);
  out
}

/// Builds one GC task namespace prefix scoped to `keyspace_id`.
fn gc_task_keyspace_prefix(tag: u8, keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, GC_TASK_TAGGED_LEN);
  out.push(tag);
  push_u32(&mut out, keyspace_id);
  out
}

/// Prefix covering every finalised GC task.
pub fn gc_task_final_prefix() -> Vec<u8> {
  gc_task_tag_prefix(GC_TASK_FINAL_TAG)
}

/// Prefix covering every finalised GC task of one target keyspace.
pub fn gc_task_final_keyspace_prefix(keyspace_id: u32) -> Vec<u8> {
  gc_task_keyspace_prefix(GC_TASK_FINAL_TAG, keyspace_id)
}

/// Key of one finalised GC task:
/// `SYS_GC_TASK('f', keyspace_id, drop_ts, org_id, task_id)`.
pub fn gc_task_key(keyspace_id: u32, drop_ts: u64, org_id: u64, task_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, GC_TASK_TAGGED_LEN + ID_LEN * 3);
  out.push(GC_TASK_FINAL_TAG);
  push_u32(&mut out, keyspace_id);
  push_u64(&mut out, drop_ts);
  push_u64(&mut out, org_id);
  push_u64(&mut out, task_id);
  out
}

/// Prefix covering every unfinalised GC task.
pub fn gc_task_open_prefix() -> Vec<u8> {
  gc_task_tag_prefix(GC_TASK_OPEN_TAG)
}

/// Prefix covering every unfinalised GC task of one target keyspace.
pub fn gc_task_open_keyspace_prefix(keyspace_id: u32) -> Vec<u8> {
  gc_task_keyspace_prefix(GC_TASK_OPEN_TAG, keyspace_id)
}

/// Key of one unfinalised GC task:
/// `SYS_GC_TASK('o', keyspace_id, org_id, task_id)`.
pub fn gc_task_open_key(keyspace_id: u32, org_id: u64, task_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, GC_TASK_TAGGED_LEN + ID_LEN * 2);
  out.push(GC_TASK_OPEN_TAG);
  push_u32(&mut out, keyspace_id);
  push_u64(&mut out, org_id);
  push_u64(&mut out, task_id);
  out
}

/// Key of the durable completion marker of one finalised GC task.
pub fn gc_task_done_key(keyspace_id: u32, org_id: u64, task_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, GC_TASK_TAGGED_LEN + ID_LEN * 2);
  out.push(GC_TASK_DONE_TAG);
  push_u32(&mut out, keyspace_id);
  push_u64(&mut out, org_id);
  push_u64(&mut out, task_id);
  out
}

/// Prefix covering every quarantined GC task.
pub fn gc_task_quarantine_prefix() -> Vec<u8> {
  gc_task_tag_prefix(GC_TASK_QUARANTINE_TAG)
}

/// Prefix covering every quarantined GC task of one target keyspace.
pub fn gc_task_quarantine_keyspace_prefix(keyspace_id: u32) -> Vec<u8> {
  gc_task_keyspace_prefix(GC_TASK_QUARANTINE_TAG, keyspace_id)
}

/// Key of one quarantined GC task:
/// `SYS_GC_TASK('q', keyspace_id, drop_ts, org_id, task_id)`.
pub fn gc_task_quarantine_key(
  keyspace_id: u32,
  drop_ts: u64,
  org_id: u64,
  task_id: u64,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_TASK, GC_TASK_TAGGED_LEN + ID_LEN * 3);
  out.push(GC_TASK_QUARANTINE_TAG);
  push_u32(&mut out, keyspace_id);
  push_u64(&mut out, drop_ts);
  push_u64(&mut out, org_id);
  push_u64(&mut out, task_id);
  out
}

/// Prefix covering every pending HNSW sync marker of one database.
pub fn hnsw_intent_db_prefix(org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_HNSW_INTENT, ID_LEN * 2);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out
}

/// Key of one pending HNSW sync marker:
/// `SYS_HNSW_INTENT(org, db, table_id, index_id, handle_space, handle)`.
///
/// The marker is addressed by the index generation `(table_id, index_id)` and
/// the complete row handle, so every transaction touching the same row and
/// index overwrites the same marker instead of stacking stale intents. The
/// marker value is the version of the latest committing main transaction.
pub fn hnsw_intent_key(
  org_id: u64,
  db_id: u64,
  table_id: u64,
  index_id: u64,
  handle_space: u8,
  handle: &[u8],
) -> Vec<u8> {
  let mut out = hnsw_intent_db_prefix(org_id, db_id);
  out.reserve(ID_LEN * 2 + 1 + handle.len());
  push_u64(&mut out, table_id);
  push_u64(&mut out, index_id);
  out.push(handle_space);
  out.extend_from_slice(handle);
  out
}

/// Row tag marking one table-lock holder inside `SYS_ADVISORY_LOCK`.
///
/// The table-lock rows share the advisory-lock table so existing CDC wakeups
/// reach every blocking waiter; the tag sits where an advisory key carries its
/// key-space discriminant and is outside [`crate::lease::AdvisoryKind`], so advisory scans
/// skip these rows instead of decoding them as leases.
pub const TABLE_LOCK_HOLDER_TAG: u8 = 0x80;
/// Row tag marking one table-lock CAS guard inside `SYS_ADVISORY_LOCK`.
pub const TABLE_LOCK_GUARD_TAG: u8 = 0x81;
/// Encoded width of one `LeaseOwnerId` inside a table-lock holder key.
const LEASE_OWNER_LEN: usize = 16;
/// Fixed tail width after the table prefix: owner, holder, mode and epoch.
const TABLE_LOCK_HOLDER_TAIL_LEN: usize = LEASE_OWNER_LEN + ID_LEN + 1 + ID_LEN;

/// Shared key prefix of one `(org, database, table)` table-lock row group.
fn table_lock_key_prefix(org_id: u64, db_id: u64, tag: u8, table_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ADVISORY_LOCK, ID_LEN * 3 + 1);
  push_u64(&mut out, org_id);
  push_u64(&mut out, db_id);
  out.push(tag);
  push_u64(&mut out, table_id);
  out
}

/// Key of one session's durable table-lock holder row.
///
/// The mode is part of the key so one session holds each acquired mode as a
/// separate row and the guard mask is the union of all holder row modes.
pub fn table_lock_holder_key(
  scope: TableLockScope,
  holder: TableLockHolderId,
  mode: u8,
  epoch: u64,
) -> Vec<u8> {
  let TableLockScope {
    org_id,
    db_id,
    table_id,
  } = scope;
  let mut out = table_lock_key_prefix(org_id, db_id, TABLE_LOCK_HOLDER_TAG, table_id);
  out.extend_from_slice(holder.owner_id.as_bytes());
  push_u64(&mut out, holder.holder_id);
  out.push(mode);
  push_u64(&mut out, epoch);
  out
}

/// Prefix covering every holder row of one table.
pub fn table_lock_holder_prefix(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  table_lock_key_prefix(org_id, db_id, TABLE_LOCK_HOLDER_TAG, table_id)
}

/// Key of the per-table CAS guard row that serializes lock transitions.
pub fn table_lock_guard_key(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  table_lock_key_prefix(org_id, db_id, TABLE_LOCK_GUARD_TAG, table_id)
}

/// Whether `key` addresses one table-lock holder or guard row.
pub fn is_table_lock_key(key: &[u8]) -> bool {
  let Some(raw) = strip_table_prefix(key, SYS_ADVISORY_LOCK) else {
    return false;
  };
  match raw.get(ID_LEN * 2) {
    Some(tag) if *tag == TABLE_LOCK_GUARD_TAG => raw.len() == ID_LEN * 3 + 1,
    Some(tag) if *tag == TABLE_LOCK_HOLDER_TAG => {
      raw.len() == ID_LEN * 3 + 1 + TABLE_LOCK_HOLDER_TAIL_LEN
    }
    _ => false,
  }
}

/// Parses one table-lock guard key into `(org, database, table)`.
pub fn parse_table_lock_guard_key(key: &[u8]) -> Option<(u64, u64, u64)> {
  let raw = strip_table_prefix(key, SYS_ADVISORY_LOCK)?;
  if raw.len() != ID_LEN * 3 + 1 || *raw.get(ID_LEN * 2)? != TABLE_LOCK_GUARD_TAG {
    return None;
  }
  Some((
    read_u64(raw.get(..8)?)?,
    read_u64(raw.get(8..16)?)?,
    read_u64(raw.get(17..25)?)?,
  ))
}

/// Decoded identity of one table-lock holder key.
pub type TableLockHolderKeyParts = (u64, u64, u64, LeaseOwnerId, u64, u8, u64);

/// Parses one table-lock holder key into `(org, database, table, owner, holder, mode, epoch)`.
pub fn parse_table_lock_holder_key(key: &[u8]) -> Option<TableLockHolderKeyParts> {
  let raw = strip_table_prefix(key, SYS_ADVISORY_LOCK)?;
  if raw.len() != ID_LEN * 3 + 1 + TABLE_LOCK_HOLDER_TAIL_LEN
    || *raw.get(ID_LEN * 2)? != TABLE_LOCK_HOLDER_TAG
  {
    return None;
  }
  let org_id = read_u64(raw.get(..8)?)?;
  let db_id = read_u64(raw.get(8..16)?)?;
  let table_id = read_u64(raw.get(17..25)?)?;
  let owner_raw: [u8; LEASE_OWNER_LEN] = raw.get(25..25 + LEASE_OWNER_LEN)?.try_into().ok()?;
  let owner_id = LeaseOwnerId::new(owner_raw);
  let holder_off = 25 + LEASE_OWNER_LEN;
  let holder_id = read_u64(raw.get(holder_off..holder_off + ID_LEN)?)?;
  let mode = *raw.get(holder_off + ID_LEN)?;
  if mode >= TABLE_LOCK_MODE_CNT {
    return None;
  }
  let epoch_off = holder_off + ID_LEN + 1;
  let epoch = read_u64(raw.get(epoch_off..epoch_off + ID_LEN)?)?;
  Some((org_id, db_id, table_id, owner_id, holder_id, mode, epoch))
}
