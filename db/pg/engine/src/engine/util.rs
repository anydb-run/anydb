//! Small engine helpers shared by the construction and lookup modules.

use anydb_spi_rel::{RelResult, ShardKey};
use anydb_store::KvRelTable;
use ihash::{HashSetExt, hash32};

use super::*;

/// Page size used by control-plane scans over static tables.
pub(crate) const SCAN_BATCH: usize = 256;

/// High bit reserved for per-session temporary schemas.
const TEMP_SCHEMA_FLAG: u64 = 1 << 63;

/// Synthetic schema identifier of one session's `pg_temp` namespace.
#[inline]
pub const fn temp_schema_id(pid: u32) -> SchemaId {
  SchemaId::new(TEMP_SCHEMA_FLAG | pid as u64)
}

/// Relation-name visible schema of one session's temporary namespace.
#[must_use]
pub fn temp_schema_name(pid: u32) -> String {
  format!("pg_temp_{pid}")
}

/// Collects every row whose handle starts with `prefix` inside `shard`.
///
/// The scan starts at `prefix` and stops on the first handle outside the
/// prefix range, so callers no longer hand-roll `scan_sql` pagination loops.
pub(crate) async fn scan_prefix_in_shard<B: KvStore>(
  table: &KvRelTable,
  txn: &mut SqlTxn<B>,
  shard: &ShardKey,
  prefix: &[u8],
) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut start = prefix.to_vec();
  let mut out = Vec::new();
  loop {
    let batch = table.scan_sql(txn, shard, &mut start, SCAN_BATCH).await?;
    let mut prefix_end = false;
    for (handle, val) in batch {
      if !handle.starts_with(prefix) {
        prefix_end = true;
        break;
      }
      out.push((handle, val));
    }
    if prefix_end || start.is_empty() || !start.starts_with(prefix) {
      break;
    }
  }
  Ok(out)
}

pub(crate) fn overload_match_score(actual_li: &[SqlType], target_li: &[SqlType]) -> Option<u32> {
  let mut score = 0_u32;
  for (&actual, &target) in actual_li.iter().zip(target_li) {
    if actual == target {
      continue;
    }
    if actual == SqlType::Unknown {
      score = score.saturating_add(2);
    } else if matches!(
      target,
      SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
    ) {
      score = score.saturating_add(4);
    } else if can_cast(actual, target, CastContext::Implicit) {
      let step = if actual.is_integer() && target.is_integer() {
        6
      } else if actual.is_numeric() && target.is_numeric() {
        8
      } else {
        12
      };
      score = score.saturating_add(step);
    } else {
      return None;
    }
  }
  Some(score)
}

/// Maximum byte length of one PostgreSQL identifier (`NAMEDATALEN - 1`).
const PG_MAX_IDENT_LEN: usize = 63;

/// Normalizes one PostgreSQL database name to its canonical storage slice.
///
/// Unquoted SQL identifiers are already lowercased by `anydb_pg_parser`, while
/// quoted identifiers keep their declared case. Engine-level normalization
/// therefore preserves case and truncates to `NAMEDATALEN - 1` bytes on a
/// valid UTF-8 boundary.
#[inline]
#[must_use]
pub fn normalize_db_name(name: &str) -> &str {
  let raw = name.as_bytes();
  if raw.len() <= PG_MAX_IDENT_LEN {
    return name;
  }
  let mut end = PG_MAX_IDENT_LEN;
  while end > 0 && !name.is_char_boundary(end) {
    end -= 1;
  }
  &name[..end]
}

/// Derives a stable non-zero identifier from a namespace and a name.
#[inline]
pub fn seed_id(namespace: &str, name: &str) -> u64 {
  let mut raw = Vec::with_capacity(namespace.len() + name.len() + 1);
  raw.extend_from_slice(namespace.as_bytes());
  raw.push(b'@');
  raw.extend_from_slice(name.as_bytes());
  // Keep seeded IDs within positive signed 64-bit bounds so index/table encoding never overflows.
  (hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1)
}

/// Allocates a collision-free derived `u32` OID inside `[0x4000_0000, 0x7FFF_FFFF]`.
#[inline]
pub(crate) fn alloc_noncolliding_oid(used: &mut HashSet<u32>, seed_bytes: &[u8]) -> u32 {
  const RANGE_START: u32 = 0x4000_0000;
  const RANGE_MAX: u32 = 0x7FFF_FFFF;
  let mut oid = RANGE_START | (hash32(seed_bytes) & 0x3FFF_FFFF);
  while !used.insert(oid) {
    oid = if oid >= RANGE_MAX {
      RANGE_START
    } else {
      oid + 1
    };
  }
  oid
}

/// Converts a non-zero `u64` identifier into `u32`, returning `None` for zero or overflow.
#[inline]
pub(crate) fn nonzero_u32(val: u64) -> Option<u32> {
  match u32::try_from(val) {
    Ok(id) if id != 0 => Some(id),
    _ => None,
  }
}
