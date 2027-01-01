//! Single-snapshot scan of `SYS_GC_LEASE` safe-point watermarks and barriers.

use anydb_spi_type::DeadlineMs;
use ihash::{HashMap, HashMapExt};

use crate::{KeyRange, KvErr, KvPair, KvResult, KvStore};

/// Reserved table identifier of `SYS_GC_LEASE` in the catalog key space.
pub const SYS_GC_LEASE_TABLE_ID: i64 = 73;
/// Record prefix `b't' || u64_be(SYS_GC_LEASE) || b'r'` shared by every lease row.
pub const SYS_GC_LEASE_PREFIX: [u8; 10] = [b't', 0, 0, 0, 0, 0, 0, 0, 73, b'r'];
/// Exclusive upper bound covering all `SYS_GC_LEASE` records.
pub const SYS_GC_LEASE_END: [u8; 10] = [b't', 0, 0, 0, 0, 0, 0, 0, 73, b's'];
/// Sub-row tag of one per-keyspace GC coordinator lease.
pub const GC_LEASE_TAG_LEASE: u8 = b'l';
/// Sub-row tag of one per-keyspace durable SSI safe point.
pub const GC_LEASE_TAG_SSI_SAFE_POINT: u8 = b's';
/// Sub-row tag of one per-keyspace durable GC watermark (`txn || gc`).
pub const GC_LEASE_TAG_WATERMARK: u8 = b'w';
/// Sub-row tag of one per-keyspace durable GC barrier (`safe_point || expire_ms`).
pub const GC_LEASE_TAG_BARRIER: u8 = b'b';
/// Sub-row tag of one compute node generation counter (ignored by floor scans).
pub const GC_LEASE_TAG_NODE_GENERATION: u8 = b'g';

/// Encoded byte width of a watermark or barrier payload pair.
const PAIR_LEN: usize = 16;
/// Encoded byte width of one GC coordinator lease payload (`owner || epoch || expire`).
const LEASE_VALUE_LEN: usize = 32;
/// Encoded byte width of one durable SSI safe point counter payload.
const SSI_SAFE_POINT_VALUE_LEN: usize = 8;
/// Fixed byte width of one keyspace identifier in a sub-row tail.
const KEYSPACE_LEN: usize = 4;
/// Fixed byte width of one node identifier in a generation sub-row tail.
const NODE_ID_LEN: usize = 8;
/// Maximum rows fetched per page of one floor scan.
const LEASE_PAGE: usize = 256;

/// Explicit safe-point floor state decoded from one snapshot of `SYS_GC_LEASE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcLeaseFloorState {
  /// No SQL/DDL lease, SSI safe point, watermark, or unexpired barrier exists.
  Unconfigured,
  /// At least one declared keyspace or unexpired barrier lacks a positive watermark.
  Blocked,
  /// All declared keyspaces carry positive watermarks clamped by any live barriers.
  Floor(u64),
}

#[derive(Default)]
struct KeyspaceLease {
  gc_safe_point: Option<u64>,
  barrier_floor: Option<u64>,
}

fn decode_pair(raw: &[u8]) -> KvResult<(u64, u64)> {
  if raw.len() != PAIR_LEN {
    return Err(KvErr::Corrupt);
  }
  let first = u64::from_be_bytes(raw[..8].try_into().map_err(|_| KvErr::Corrupt)?);
  let second = u64::from_be_bytes(raw[8..].try_into().map_err(|_| KvErr::Corrupt)?);
  Ok((first, second))
}

fn decode_keyspace(tail: &[u8]) -> KvResult<u32> {
  let raw: [u8; KEYSPACE_LEN] = tail.try_into().map_err(|_| KvErr::Corrupt)?;
  Ok(u32::from_be_bytes(raw))
}

fn min_optional(cur: Option<u64>, next: u64) -> Option<u64> {
  Some(cur.map_or(next, |prev| prev.min(next)))
}

fn apply_pair(
  pair: &KvPair,
  now_ms: u64,
  state_map: &mut HashMap<u32, KeyspaceLease>,
) -> KvResult<()> {
  let tail = pair
    .key
    .strip_prefix(SYS_GC_LEASE_PREFIX.as_slice())
    .ok_or(KvErr::Corrupt)?;
  let (&tag, rest) = tail.split_first().ok_or(KvErr::Corrupt)?;
  match tag {
    GC_LEASE_TAG_NODE_GENERATION => {
      if rest.len() != NODE_ID_LEN || pair.val.len() != 8 {
        return Err(KvErr::Corrupt);
      }
    }
    GC_LEASE_TAG_LEASE => {
      if rest.len() != KEYSPACE_LEN || pair.val.len() != LEASE_VALUE_LEN {
        return Err(KvErr::Corrupt);
      }
      let keyspace_id = decode_keyspace(rest)?;
      state_map.entry(keyspace_id).or_default();
    }
    GC_LEASE_TAG_SSI_SAFE_POINT => {
      if rest.len() != KEYSPACE_LEN || pair.val.len() != SSI_SAFE_POINT_VALUE_LEN {
        return Err(KvErr::Corrupt);
      }
      let keyspace_id = decode_keyspace(rest)?;
      state_map.entry(keyspace_id).or_default();
    }
    GC_LEASE_TAG_WATERMARK => {
      if rest.len() != KEYSPACE_LEN {
        return Err(KvErr::Corrupt);
      }
      let keyspace_id = decode_keyspace(rest)?;
      let (_txn_safe_point, gc_safe_point) = decode_pair(&pair.val)?;
      let state = state_map.entry(keyspace_id).or_default();
      state.gc_safe_point = min_optional(state.gc_safe_point, gc_safe_point);
    }
    GC_LEASE_TAG_BARRIER => {
      if rest.len() <= KEYSPACE_LEN {
        return Err(KvErr::Corrupt);
      }
      let keyspace_id = decode_keyspace(&rest[..KEYSPACE_LEN])?;
      let (safe_point, expire_ts_ms) = decode_pair(&pair.val)?;
      if expire_ts_ms > now_ms {
        let state = state_map.entry(keyspace_id).or_default();
        state.barrier_floor = min_optional(state.barrier_floor, safe_point);
      }
    }
    _ => return Err(KvErr::Corrupt),
  }
  Ok(())
}

fn next_key(key: &[u8]) -> Option<Vec<u8>> {
  let mut out = key.to_vec();
  for idx in (0..out.len()).rev() {
    if out[idx] != u8::MAX {
      out[idx] = out[idx].saturating_add(1);
      out.truncate(idx.saturating_add(1));
      return Some(out);
    }
  }
  None
}

async fn scan_rows<B: KvStore>(
  backend: &B,
  now_ms: u64,
  deadline: DeadlineMs,
) -> KvResult<HashMap<u32, KeyspaceLease>> {
  let end = SYS_GC_LEASE_END.to_vec();
  let mut cursor = SYS_GC_LEASE_PREFIX.to_vec();
  let mut state_map = HashMap::with_capacity(8);
  loop {
    let pair_li = backend
      .scan(
        &KeyRange::forward(cursor.clone(), end.clone(), LEASE_PAGE),
        None,
        Some(deadline),
      )
      .await?;
    let Some(last) = pair_li.last().map(|pair| pair.key.clone()) else {
      break;
    };
    let full_page = pair_li.len() == LEASE_PAGE;
    for pair in pair_li {
      apply_pair(&pair, now_ms, &mut state_map)?;
    }
    if !full_page {
      break;
    }
    let Some(next) = next_key(&last) else {
      break;
    };
    if next >= end {
      break;
    }
    cursor = next;
  }
  Ok(state_map)
}

/// Loads the explicit GC floor state across `SYS_GC_LEASE` at `LATEST`.
///
/// The scan runs without opening a snapshot transaction or registering shard
/// `read.guard` leases (`read_ts = None`), ignores node generation rows and
/// expired barriers, and folds every declared keyspace watermark with its
/// unexpired barrier floor. Because barrier installation and watermark
/// advancement arbitrate under the per-keyspace watermark lock and watermarks
/// advance monotonically, reading at `LATEST` never observes a floor ahead of
/// any committed barrier. Any unknown row tag or malformed payload returns
/// [`KvErr::Corrupt`]. Returns:
/// - [`GcLeaseFloorState::Unconfigured`] when no SQL/DDL lease, SSI safe point,
///   watermark, or unexpired barrier row is present;
/// - [`GcLeaseFloorState::Blocked`] when any declared keyspace or unexpired barrier
///   lacks a positive watermark or clamps to zero;
/// - [`GcLeaseFloorState::Floor`] when every declared keyspace provides a positive
///   clamped watermark.
pub async fn scan_gc_lease_floor_state<B: KvStore>(
  backend: &B,
  now_ms: u64,
  deadline: DeadlineMs,
) -> KvResult<GcLeaseFloorState> {
  let state_map = scan_rows(backend, now_ms, deadline).await?;
  if state_map.is_empty() {
    return Ok(GcLeaseFloorState::Unconfigured);
  }
  let mut floor: Option<u64> = None;
  for state in state_map.values() {
    let Some(gc_safe_point) = state.gc_safe_point else {
      return Ok(GcLeaseFloorState::Blocked);
    };
    if gc_safe_point == 0 {
      return Ok(GcLeaseFloorState::Blocked);
    }
    let allowed = state
      .barrier_floor
      .map_or(gc_safe_point, |barrier| gc_safe_point.min(barrier));
    if allowed == 0 {
      return Ok(GcLeaseFloorState::Blocked);
    }
    floor = Some(floor.map_or(allowed, |cur| cur.min(allowed)));
  }
  Ok(floor.map_or(GcLeaseFloorState::Blocked, GcLeaseFloorState::Floor))
}

/// Loads the minimum allowed GC floor across one snapshot of `SYS_GC_LEASE`.
///
/// Fails closed with `Ok(None)` for both [`GcLeaseFloorState::Unconfigured`] and
/// [`GcLeaseFloorState::Blocked`], preserving strict SQL/DDL safe-point safety.
pub async fn scan_gc_lease_floor<B: KvStore>(
  backend: &B,
  now_ms: u64,
  deadline: DeadlineMs,
) -> KvResult<Option<u64>> {
  match scan_gc_lease_floor_state(backend, now_ms, deadline).await? {
    GcLeaseFloorState::Floor(ts) => Ok(Some(ts)),
    GcLeaseFloorState::Unconfigured | GcLeaseFloorState::Blocked => Ok(None),
  }
}
