//! Control-plane key/value codecs, argument parsing, and access checks for single-DB `FLUSHDB`.
//!
//! All control records live under `SYS_VALKEY_DOMAIN_PREFIX || org_be8`, which is
//! strictly disjoint from every Valkey data range (`v...`):
//! - `b'd' || resource_be8 || db_be8`: published active generation slot for one
//!   logical database (`active_gen_be8 || epoch_be8`).
//! - `b'f' || resource_be8 || db_be8 || retired_gen_be8`: durable reclaim task
//!   for one retired physical database generation.
//! - `b'h'`: dedicated org-wide monotonic allocator for `FLUSHDB` primary
//!   generations (8-byte BE `u64`, strictly in `(FLUSH_GEN_BASE, u64::MAX)` so
//!   it never collides with `replica::Receiver::reserve` (`b'g'`) or initial
//!   primary `resource.get()` generations below `FLUSH_GEN_BASE`).
//! - `b'r' || resource_be8 || node_be8 || core_be4`: existing worker-core
//!   reader leases written by `replica::ReaderBoard`.

use anydb_base::OrgId;
use anydb_ddl::{SYS_VALKEY_DOMAIN_PREFIX, ValkeyDbHead, valkey_db_end, valkey_db_head};
use anydb_valkey_proto::CmdArg;

use crate::{
  Access, Failure, Result,
  replica::{open_control_frame_raw, seal_control_frame_raw},
  storage::SYNTAX,
};

/// Per-database published generation slot tag (`b'd'`).
pub(super) const DB_SLOT_TAG: u8 = b'd';
/// Per-database retired-generation reclaim task tag (`b'f'`).
pub(super) const FLUSH_TASK_TAG: u8 = b'f';
/// Exclusive end tag covering all flush task keys (`b'f' + 1 == b'g'`).
pub(super) const FLUSH_TASK_END_TAG: u8 = b'g';
/// Dedicated org-wide monotonic allocator tag for `FLUSHDB` generations (`b'h'`).
pub(super) const FLUSH_GEN_ALLOC_TAG: u8 = b'h';
/// Exclusive base reserving the upper half of `u64` for `FLUSHDB`-allocated generations.
///
/// Initial primary generations equal `resource.get()` (`1..FLUSH_GEN_BASE`), so
/// generations allocated in `(FLUSH_GEN_BASE, u64::MAX)` never collide with any
/// resource's initial data in the same org.
pub(super) const FLUSH_GEN_BASE: u64 = 1_u64 << 63;
/// Existing worker-core aggregated reader lease tag (`replica::reader`).
pub(super) const READER_TAG: u8 = b'r';
/// Exclusive end tag immediately following `READER_TAG`.
pub(super) const READER_END_TAG: u8 = b's';

const FLUSH_GEN_MAGIC: [u8; 4] = *b"VKFG";
const DB_SLOT_MAGIC: [u8; 4] = *b"VKDS";
const FLUSH_TASK_MAGIC: [u8; 4] = *b"VKFT";

const FLUSH_GEN_VAL_LEN: usize = 8;
const DB_SLOT_VAL_LEN: usize = 16;
const FLUSH_TASK_HEAD_LEN: usize = 12;
const FLUSH_TASK_SUFFIX_LEN: usize = 16;
const READER_EDGE_LEN: usize = 8;

/// Error returned when a caller lacks full-database management authorization.
pub(super) const DENIED: Failure = Failure::Command("NOPERM access denied");
/// Error returned when a mutating command targets a read-only replica.
pub(super) const READ_ONLY: Failure =
  Failure::Command("READONLY You can't write against a read only replica.");
/// Error returned when concurrent `FLUSHDB` holds the database slot lock.
pub(super) const FLUSH_BUSY: Failure = Failure::Command("ERR flushdb in progress");
/// Error returned when `FLUSHDB SYNC` is canceled through its abort token.
pub(super) const FLUSH_CANCELED: Failure = Failure::Command("ERR flushdb canceled");
/// Error returned when `FLUSHDB SYNC` cannot finish because reclaim is blocked.
pub(super) const FLUSH_BLOCKED: Failure = Failure::Command("ERR flushdb reclaim blocked");

/// Execution mode parsed from `FLUSHDB [(ASYNC | SYNC)]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushMode {
  /// Publish the new empty generation atomically and reclaim the old range asynchronously.
  Async,
  /// Publish the new empty generation atomically and wait until its retired range is reclaimed.
  Sync,
}

/// Published active generation and monotonic flush counter for one logical database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DbSlot {
  /// Physical generation currently serving reads and writes for this database.
  pub active_gen: u64,
  /// Monotonic counter incremented on every committed `FLUSHDB`.
  pub epoch: u64,
}

/// Durable reclaim task for one retired physical database generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushTask {
  /// Logical database identifier owning the retired range.
  pub db_id: u64,
  /// Retired physical generation to delete once unpinned.
  pub retired_gen: u64,
  /// Cumulative count of keys deleted by completed `delete_range` calls.
  pub deleted: u64,
  /// Resume lower bound inside the retired database (`empty` starts at the DB lower bound).
  pub cursor: Vec<u8>,
}

/// Parses optional `ASYNC` or `SYNC` mode for `FLUSHDB [(ASYNC | SYNC)]`.
///
/// Matches Valkey 9.2.2 defaults: omitting the option selects `FlushMode::Sync`.
pub fn parse_flush_mode(args: &[CmdArg<'_>]) -> Result<FlushMode> {
  match args {
    [] => Ok(FlushMode::Sync),
    [opt] if opt.as_bytes().eq_ignore_ascii_case(b"ASYNC") => Ok(FlushMode::Async),
    [opt] if opt.as_bytes().eq_ignore_ascii_case(b"SYNC") => Ok(FlushMode::Sync),
    _ => Err(SYNTAX),
  }
}

/// Enforces full-database management authorization and rejects read-only replicas.
pub fn check_flush_access(access: &Access) -> Result<()> {
  if !access.prefix.is_empty() || !access.read || !access.write {
    return Err(DENIED);
  }
  if access.replica {
    return Err(READ_ONLY);
  }
  Ok(())
}

/// Validates that an organization identifier is non-zero.
pub(super) fn validate_org(org: OrgId) -> Result<()> {
  (org.get() != 0).then_some(()).ok_or(Failure::Storage)
}

/// Validates that a physical generation is neither reserved sentinel (`0` or `u64::MAX`).
pub(super) fn validate_gen(generation: u64) -> Result<()> {
  (!matches!(generation, 0 | u64::MAX))
    .then_some(())
    .ok_or(Failure::Storage)
}

/// Validates that a resource identifier stays inside the initial primary generation range.
pub(super) fn validate_flush_resource(resource: u64) -> Result<()> {
  (resource != 0 && resource < FLUSH_GEN_BASE)
    .then_some(())
    .ok_or(Failure::Storage)
}

/// Builds the control-key prefix `[0x01, b'v', org_be8, tag]`.
pub(super) fn control_key(org: OrgId, tag: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(tag);
  out
}

/// Control key for the dedicated org-wide `FLUSHDB` generation allocator (`b'h'`).
pub(super) fn flush_gen_alloc_key(org: OrgId) -> Vec<u8> {
  control_key(org, FLUSH_GEN_ALLOC_TAG)
}

/// Encodes the persisted `FLUSHDB` generation allocator counter inside `AnyFrame v1`.
pub(super) fn encode_flush_gen(generation: u64) -> Result<Vec<u8>> {
  if generation <= FLUSH_GEN_BASE || generation == u64::MAX {
    return Err(Failure::Storage);
  }
  seal_control_frame_raw(FLUSH_GEN_MAGIC, &generation.to_le_bytes()).map_err(|()| Failure::Storage)
}

/// Decodes and validates the persisted `FLUSHDB` generation allocator counter.
pub(super) fn decode_flush_gen(raw: &[u8]) -> Result<u64> {
  let payload = open_control_frame_raw(FLUSH_GEN_MAGIC, raw).map_err(|()| Failure::Storage)?;
  let word: [u8; FLUSH_GEN_VAL_LEN] = payload.try_into().map_err(|_| Failure::Storage)?;
  let last = u64::from_le_bytes(word);
  if last < FLUSH_GEN_BASE || last == u64::MAX {
    return Err(Failure::Storage);
  }
  Ok(last)
}

/// Control key storing the published active generation slot of one logical database.
pub fn db_slot_key(org: OrgId, resource: u64, db: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1 + 16);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(DB_SLOT_TAG);
  out.extend_from_slice(&resource.to_be_bytes());
  out.extend_from_slice(&db.to_be_bytes());
  out
}

/// Prefix matching every pending flush reclaim task belonging to `(org, resource)`.
pub(super) fn flush_task_prefix(org: OrgId, resource: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1 + 8);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(FLUSH_TASK_TAG);
  out.extend_from_slice(&resource.to_be_bytes());
  out
}

/// Strict exclusive upper bound for scanning flush reclaim tasks of `(org, resource)`.
pub(super) fn flush_task_prefix_end(org: OrgId, resource: u64) -> Vec<u8> {
  match resource.checked_add(1) {
    Some(next) => flush_task_prefix(org, next),
    None => control_key(org, FLUSH_TASK_END_TAG),
  }
}

/// Control key storing the durable reclaim task for one retired DB generation.
pub fn flush_task_key(org: OrgId, resource: u64, db: u64, retired_gen: u64) -> Vec<u8> {
  let mut out = flush_task_prefix(org, resource);
  out.reserve(FLUSH_TASK_SUFFIX_LEN);
  out.extend_from_slice(&db.to_be_bytes());
  out.extend_from_slice(&retired_gen.to_be_bytes());
  out
}

/// Extracts `(db_id, retired_gen)` from a flush task key under `prefix`.
pub(super) fn decode_task_identity(prefix: &[u8], raw_key: &[u8]) -> Option<(u64, u64)> {
  let suffix = raw_key.strip_prefix(prefix)?;
  let body: [u8; FLUSH_TASK_SUFFIX_LEN] = suffix.try_into().ok()?;
  let db_id = u64::from_be_bytes(body[..8].try_into().ok()?);
  let retired_gen = u64::from_be_bytes(body[8..].try_into().ok()?);
  Some((db_id, retired_gen))
}

/// Prefix matching every durable reader lease belonging to `(org, resource)`.
pub(super) fn reader_resource_prefix(org: OrgId, resource: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 8 + 1 + 8);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(READER_TAG);
  out.extend_from_slice(&resource.to_be_bytes());
  out
}

/// Strict exclusive upper bound for scanning reader leases of `(org, resource)`.
pub(super) fn reader_resource_end(org: OrgId, resource: u64) -> Vec<u8> {
  match resource.checked_add(1) {
    Some(next) => reader_resource_prefix(org, next),
    None => control_key(org, READER_END_TAG),
  }
}

/// Encodes one published database slot into `AnyFrame v1` with little-endian payload.
pub(super) fn encode_db_slot(slot: DbSlot) -> Result<Vec<u8>> {
  validate_gen(slot.active_gen)?;
  let mut body = Vec::with_capacity(DB_SLOT_VAL_LEN);
  body.extend_from_slice(&slot.active_gen.to_le_bytes());
  body.extend_from_slice(&slot.epoch.to_le_bytes());
  seal_control_frame_raw(DB_SLOT_MAGIC, &body).map_err(|()| Failure::Storage)
}

/// Decodes and validates one published database slot payload.
pub(super) fn decode_db_slot(raw: &[u8]) -> Result<DbSlot> {
  let payload = open_control_frame_raw(DB_SLOT_MAGIC, raw).map_err(|()| Failure::Storage)?;
  let body: [u8; DB_SLOT_VAL_LEN] = payload.try_into().map_err(|_| Failure::Storage)?;
  let active_gen = u64::from_le_bytes(body[..8].try_into().map_err(|_| Failure::Storage)?);
  let epoch = u64::from_le_bytes(body[8..].try_into().map_err(|_| Failure::Storage)?);
  validate_gen(active_gen)?;
  Ok(DbSlot { active_gen, epoch })
}

/// Encodes one durable flush reclaim task payload inside `AnyFrame v1`.
pub(super) fn encode_flush_task(task: &FlushTask) -> Result<Vec<u8>> {
  validate_gen(task.retired_gen)?;
  let cursor_len = u32::try_from(task.cursor.len()).map_err(|_| Failure::Storage)?;
  let mut body = Vec::with_capacity(FLUSH_TASK_HEAD_LEN + task.cursor.len());
  body.extend_from_slice(&task.deleted.to_le_bytes());
  body.extend_from_slice(&cursor_len.to_le_bytes());
  body.extend_from_slice(&task.cursor);
  seal_control_frame_raw(FLUSH_TASK_MAGIC, &body).map_err(|()| Failure::Storage)
}

/// Decodes and validates one durable flush reclaim task payload.
pub(super) fn decode_flush_task(db_id: u64, retired_gen: u64, raw: &[u8]) -> Result<FlushTask> {
  validate_gen(retired_gen)?;
  let payload = open_control_frame_raw(FLUSH_TASK_MAGIC, raw).map_err(|()| Failure::Storage)?;
  let (head, cursor) = payload
    .split_first_chunk::<FLUSH_TASK_HEAD_LEN>()
    .ok_or(Failure::Storage)?;
  let deleted = u64::from_le_bytes(head[..8].try_into().map_err(|_| Failure::Storage)?);
  let cursor_len = usize::try_from(u32::from_le_bytes(
    head[8..12].try_into().map_err(|_| Failure::Storage)?,
  ))
  .map_err(|_| Failure::Storage)?;
  if cursor.len() != cursor_len {
    return Err(Failure::Storage);
  }
  Ok(FlushTask {
    db_id,
    retired_gen,
    deleted,
    cursor: cursor.to_vec(),
  })
}

/// Decodes one durable reader lease payload compatible with `replica::reader`.
pub(super) fn decode_reader_lease_pins(raw: &[u8]) -> Result<(u64, Vec<u64>)> {
  let (head, body) = raw
    .split_first_chunk::<READER_EDGE_LEN>()
    .ok_or(Failure::Storage)?;
  if !body.len().is_multiple_of(READER_EDGE_LEN) {
    return Err(Failure::Storage);
  }
  let expire_ms = u64::from_be_bytes(*head);
  let mut gens = Vec::with_capacity(body.len() / READER_EDGE_LEN);
  for word in body.as_chunks::<READER_EDGE_LEN>().0 {
    let generation = u64::from_be_bytes(*word);
    validate_gen(generation)?;
    gens.push(generation);
  }
  if !gens.windows(2).all(|pair| pair[0] < pair[1]) {
    return Err(Failure::Storage);
  }
  if expire_ms == 0 && !gens.is_empty() {
    return Err(Failure::Storage);
  }
  Ok((expire_ms, gens))
}

pub(super) type RangeBounds = (Vec<u8>, Vec<u8>);

/// Returns the half-open `[start, end)` data range for one retired physical database.
pub(super) fn reclaim_db_bounds(head: ValkeyDbHead) -> RangeBounds {
  (
    valkey_db_head(head.org_id, head.org_gen, head.space, head.db_id),
    valkey_db_end(head.org_id, head.org_gen, head.space, head.db_id),
  )
}

/// Advances a paginated KV scan cursor strictly past `last_key` via `last_key || 0x00`.
#[inline]
pub(super) fn next_scan_cursor(last_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(last_key.len() + 1);
  out.extend_from_slice(last_key);
  out.push(0);
  out
}

/// Allocates the next `FLUSHDB` generation strictly in `(FLUSH_GEN_BASE, u64::MAX)`.
pub(super) fn next_available_flush_gen(last: u64, resource: u64, current_gen: u64) -> Result<u64> {
  let base = last.max(FLUSH_GEN_BASE);
  let mut next = base.checked_add(1).ok_or(Failure::Storage)?;
  for _ in 0..2 {
    if next == resource || next == current_gen {
      next = next.checked_add(1).ok_or(Failure::Storage)?;
    }
  }
  if next <= FLUSH_GEN_BASE {
    return Err(Failure::Storage);
  }
  validate_gen(next)?;
  Ok(next)
}
