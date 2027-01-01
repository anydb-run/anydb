//! Persisted partitioned scrub state, checkpoints, and deferred repair helpers (`SY1_43`).

use core::{cmp::Reverse, time::Duration};
use std::{collections::VecDeque, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_heal::{HealCheckpoint, ObjHealCursor};
use anydb_obj_pool::PoolCluster;
use anydb_spi_obj::{CodecKind, ListCursor, ObjKey, ObjStore, PutCond};
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};
use hio_ctrl::ExpBackoff;
use ihash::{HashMap, HashSet};
use log::warn;

pub(super) const DEFAULT_DEFERRED_CAP: usize = 4096;
pub(super) const MAX_PENDING_ORPHANS_PER_PART: usize = 1024;
pub(super) const RESOLVE_CONCURRENCY: usize = 32;
pub(super) const MIN_RETRY_BACKOFF: Duration = Duration::from_millis(10);
pub(super) const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5);
pub(super) const SCRUB_STATE_KEY: &str = "sys/heal/scrub_cursor/v1";
pub(super) const SCRUB_STATE_PREFIX: &str = "sys/heal/";
const SCRUB_MAGIC: [u8; 4] = *b"HSCR";
const SCRUB_VERSION: u16 = 1;
const PART_MAGIC: [u8; 4] = *b"HPRT";
const PART_VERSION: u16 = 2;

pub(super) type PartitionId = (u32, u32);
pub(super) type RepairEntry = (Option<PartitionId>, u32, ObjKey);
pub(super) type PersistedCkpt = (String, u64, u64, u64);
pub(super) type PersistedOrphanGc = (String, u32, u32, u64, u32);
pub(super) type PartFingerprint = (
  Option<String>,
  bool,
  Option<PersistedCkpt>,
  Vec<PersistedOrphanGc>,
);
pub(super) type PersistedPart = (u32, u32, Option<String>, bool, Option<PersistedCkpt>);
pub(super) type PersistedScrubState = (u64, Option<String>, Vec<PersistedPart>);
pub(super) type PersistedPartState = (
  u64,
  PartitionId,
  Option<String>,
  bool,
  Option<PersistedCkpt>,
  Vec<PersistedOrphanGc>,
);
pub(super) type DeferredKey = (ObjKey, Option<PartitionId>, u32, Instant);

/// Picks the next degraded partition to catch up in round-robin order.
pub(super) fn pick_catchup_partition<B>(
  partitions: &HashMap<PartitionId, PartitionState<B>>,
  gstr: &str,
  last_pid: &mut Option<PartitionId>,
) -> Option<(PartitionId, Option<String>)> {
  let mut deg: Vec<_> = partitions
    .iter()
    .filter(|(_, p)| p.degraded && p.last_key.as_deref() < Some(gstr))
    .map(|(&pid, p)| (pid, p.last_key.clone()))
    .collect();
  deg.sort_by_key(|(pid, _)| *pid);
  let chosen = deg
    .iter()
    .find(|(pid, _)| last_pid.is_none_or(|last| *pid > last))
    .or_else(|| deg.first())
    .cloned()?;
  *last_pid = Some(chosen.0);
  Some(chosen)
}

/// Picks the next ready inflight partition, rotating fairly among equal priorities.
pub(super) fn pick_inflight_partition<B>(
  partitions: &HashMap<PartitionId, PartitionState<B>>,
  now: Instant,
  last_pid: &mut Option<PartitionId>,
) -> Option<(PartitionId, ObjKey)> {
  let mut cands: Vec<_> = partitions
    .iter()
    .filter_map(|(&pid, p)| {
      p.inflight
        .as_ref()
        .filter(|i| i.retry_at <= now)
        .map(|i| (Reverse(p.degraded), pid, i.key.clone()))
    })
    .collect();
  cands.sort_by_key(|c| (c.0, c.1));
  let best_prio = cands.first()?.0;
  let equal: Vec<_> = cands.iter().filter(|c| c.0 == best_prio).collect();
  let chosen = equal
    .iter()
    .find(|c| last_pid.is_none_or(|last| c.1 > last))
    .or_else(|| equal.first())?;
  *last_pid = Some(chosen.1);
  Some((chosen.1, chosen.2.clone()))
}

#[derive(Debug, Clone)]
pub(super) struct InflightObj {
  pub(super) key: ObjKey,
  pub(super) generation: u64,
  pub(super) cursor: ObjHealCursor,
  pub(super) attempts: u32,
  pub(super) retry_at: Instant,
}

#[derive(Debug, Clone)]
pub(super) struct PendingOrphanGc {
  pub(super) key: ObjKey,
  pub(super) pool_id: u32,
  pub(super) set_id: u32,
  pub(super) version: u64,
  pub(super) chunk_cnt: u32,
  pub(super) attempts: u32,
  pub(super) retry_at: Instant,
}

pub(super) struct PartitionState<B> {
  pub(super) last_key: Option<String>,
  pub(super) degraded: bool,
  pub(super) dirty: bool,
  pub(super) inflight: Option<InflightObj>,
  pub(super) pending_orphans: Vec<PendingOrphanGc>,
  pub(super) stage_sweep_cursor: Option<ListCursor>,
  pub(super) drive_li: Vec<B>,
  /// Fingerprint of the last snapshot written to this partition's drives.
  pub(super) persisted: Option<PartFingerprint>,
}

impl<B> Default for PartitionState<B> {
  fn default() -> Self {
    Self {
      last_key: None,
      degraded: false,
      dirty: false,
      inflight: None,
      pending_orphans: Vec::new(),
      stage_sweep_cursor: None,
      drive_li: Vec::new(),
      persisted: None,
    }
  }
}

pub(super) enum ItemOutcome {
  Done,
  Defer(Option<PartitionId>),
  PausedBudget,
  BudgetExhausted,
  Stopped,
}

pub(super) fn retry_backoff(attempts: u32) -> Duration {
  ExpBackoff::from_duration(MIN_RETRY_BACKOFF, MAX_RETRY_BACKOFF).equal_jitter_delay(attempts)
}

fn encode_framed(magic: [u8; 4], version: u16, payload: Vec<u8>) -> Vec<u8> {
  let mut out = Vec::with_capacity(6 + payload.len() + 4);
  out.extend_from_slice(&magic);
  out.extend_from_slice(&version.to_le_bytes());
  out.extend_from_slice(&payload);
  out.resize(out.len() + TAG_TRAILER_LEN, 0);
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  out
}

fn decode_framed(raw: &[u8], magic: [u8; 4], version: u16) -> Option<&[u8]> {
  let body = verify_tagged_frame(raw)?;
  (body.len() >= 6 && body[..4] == magic && u16::from_le_bytes([body[4], body[5]]) == version)
    .then_some(&body[6..])
}

pub(super) fn encode_scrub_state(state: &PersistedScrubState) -> Vec<u8> {
  encode_framed(SCRUB_MAGIC, SCRUB_VERSION, icode::encode(state))
}

pub(super) fn decode_scrub_state(raw: &[u8]) -> Option<PersistedScrubState> {
  decode_framed(raw, SCRUB_MAGIC, SCRUB_VERSION).and_then(|body| icode::decode(body).ok())
}

pub(super) fn part_state_key((pool_id, set_id): PartitionId) -> Option<ObjKey> {
  ObjKey::parse(&format!("sys/heal/part/{pool_id}_{set_id}/v1")).ok()
}

pub(super) fn encode_part_state(state: &PersistedPartState) -> Vec<u8> {
  encode_framed(PART_MAGIC, PART_VERSION, icode::encode(state))
}

pub(super) fn decode_part_state(raw: &[u8]) -> Option<PersistedPartState> {
  decode_framed(raw, PART_MAGIC, PART_VERSION).and_then(|body| icode::decode(body).ok())
}

pub(super) async fn read_part_state<B: ObjStore>(
  pid: PartitionId,
  drive_li: &[B],
) -> Option<PersistedPartState> {
  let pkey = part_state_key(pid)?;
  let mut best: Option<PersistedPartState> = None;
  for drive in drive_li {
    if let Ok(obj) = drive.get(&pkey).await
      && let Some(cand) = decode_part_state(&obj.data)
      && cand.1 == pid
      && best.as_ref().is_none_or(|cur| cand.0 > cur.0)
    {
      best = Some(cand);
    }
  }
  best
}

pub(super) async fn read_scrub_state<B: ObjStore>(drive_li: &[B]) -> Option<PersistedScrubState> {
  let skey = ObjKey::parse(SCRUB_STATE_KEY).ok()?;
  let mut best: Option<PersistedScrubState> = None;
  for drive in drive_li {
    if let Ok(obj) = drive.get(&skey).await
      && let Some(cand) = decode_scrub_state(&obj.data)
      && best.as_ref().is_none_or(|cur| cand.0 > cur.0)
    {
      best = Some(cand);
    }
  }
  best
}

pub(super) async fn resolve_key_partition<B: ObjStore + Clone, M: ObjStore + Clone>(
  pool: &PoolCluster<B, M>,
  key: &ObjKey,
) -> PartitionId {
  match pool.locator_async(key).await {
    Ok(Some(loc)) => (loc.pool_id.0, loc.set_id.0),
    Ok(None) => (0, 0),
    Err(err) => {
      warn!("obj heal resolve_key_partition failed for {key:?}: {err}");
      (0, 0)
    }
  }
}

pub(super) fn record_partition_drives<B: Clone>(
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  pid: PartitionId,
  drive_li: &[B],
) {
  let entry = partitions.entry(pid).or_default();
  if entry.drive_li.len() != drive_li.len() {
    entry.drive_li = drive_li.to_vec();
  }
}

fn decode_inflight_ckpt(ckpt: Option<PersistedCkpt>) -> Option<InflightObj> {
  let (raw, generation, chunk, off) = ckpt?;
  Some(InflightObj {
    key: ObjKey::parse(&raw).ok()?,
    generation,
    cursor: ObjHealCursor {
      chunk_idx: usize::try_from(chunk).ok()?,
      resume_shard_off: off,
      checkpoint: HealCheckpoint::default(),
    },
    attempts: 0,
    retry_at: Instant::now(),
  })
}

pub(super) fn apply_persisted_snapshot<B>(
  seq: &mut u64,
  global_cursor: &mut Option<ListCursor>,
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  (st_seq, st_cursor, st_parts): PersistedScrubState,
) {
  if st_seq >= *seq {
    *global_cursor = st_cursor.map(ListCursor::new);
  }
  *seq = (*seq).max(st_seq);
  for (pool_id, set_id, last_key, degraded, ckpt) in st_parts {
    let inf = decode_inflight_ckpt(ckpt);
    let entry = partitions.entry((pool_id, set_id)).or_default();
    entry.last_key = last_key;
    entry.degraded |= degraded;
    entry.inflight = entry.inflight.take().or(inf);
  }
}

pub(super) fn upsert_pending_orphan<B>(
  part: &mut PartitionState<B>,
  key: &ObjKey,
  (pool_id, set_id, version, chunk_cnt): (u32, u32, u64, u32),
  retry_at: Instant,
) -> bool {
  if let Some(existing) = part
    .pending_orphans
    .iter_mut()
    .find(|o| o.key == *key && o.pool_id == pool_id && o.set_id == set_id && o.version == version)
  {
    let next_cnt = existing.chunk_cnt.max(chunk_cnt);
    if next_cnt != existing.chunk_cnt {
      existing.chunk_cnt = next_cnt;
      part.dirty = true;
    }
    return true;
  }
  if part.pending_orphans.len() >= MAX_PENDING_ORPHANS_PER_PART {
    return false;
  }
  part.pending_orphans.push(PendingOrphanGc {
    key: key.clone(),
    pool_id,
    set_id,
    version,
    chunk_cnt,
    attempts: 0,
    retry_at,
  });
  part.dirty = true;
  true
}

fn encode_pending_orphans(items: &[PendingOrphanGc]) -> Vec<PersistedOrphanGc> {
  let mut out: Vec<PersistedOrphanGc> = items
    .iter()
    .map(|o| {
      (
        o.key.as_str().to_owned(),
        o.pool_id,
        o.set_id,
        o.version,
        o.chunk_cnt,
      )
    })
    .collect();
  out.sort_unstable_by(|a, b| (a.0.as_str(), a.1, a.2, a.3).cmp(&(b.0.as_str(), b.1, b.2, b.3)));
  out
}

pub(super) fn apply_persisted_part_snapshot<B>(
  seq: &mut u64,
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  (st_seq, pid, last_key, degraded, ckpt, orphans): PersistedPartState,
) {
  *seq = (*seq).max(st_seq);
  let inf = decode_inflight_ckpt(ckpt);
  let entry = partitions.entry(pid).or_default();
  entry.last_key = last_key;
  entry.degraded |= degraded;
  entry.inflight = entry.inflight.take().or(inf);
  let now = Instant::now();
  for (raw_key, pool_id, set_id, version, chunk_cnt) in orphans {
    if let Ok(key) = ObjKey::parse(&raw_key) {
      let _ = upsert_pending_orphan(entry, &key, (pool_id, set_id, version, chunk_cnt), now);
    }
  }
  entry.dirty = false;
  entry.persisted = Some((
    entry.last_key.clone(),
    entry.degraded,
    encode_inflight(entry.inflight.as_ref()),
    encode_pending_orphans(&entry.pending_orphans),
  ));
}

pub(super) async fn load_persisted_snapshots<B: ObjStore + Clone, M: ObjStore + Clone>(
  pool: &PoolCluster<B, M>,
  stop: &Shutdown,
  probed_drives: &mut HashSet<PartitionId>,
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
) -> (Vec<PersistedScrubState>, Vec<PersistedPartState>) {
  let mut collected_global = Vec::new();
  let mut collected_parts = Vec::new();
  for (pool_id, set_id, drive_li) in pool.ec_partition_drives() {
    if stop.hit() {
      break;
    }
    let pid = (pool_id.0, set_id.0);
    if !probed_drives.insert(pid) {
      continue;
    }
    record_partition_drives(partitions, pid, &drive_li);
    if let Some(st) = read_scrub_state(&drive_li).await {
      collected_global.push(st);
    }
    if let Some(pst) = read_part_state(pid, &drive_li).await {
      collected_parts.push(pst);
    }
  }
  collected_global.sort_by_key(|st| st.0);
  collected_parts.sort_by_key(|st| st.0);
  (collected_global, collected_parts)
}

fn encode_inflight(inf: Option<&InflightObj>) -> Option<PersistedCkpt> {
  inf.map(|i| {
    (
      i.key.as_str().to_owned(),
      i.generation,
      i.cursor.chunk_idx as u64,
      i.cursor.resume_shard_off,
    )
  })
}

pub(super) async fn persist_scrub_snapshot<B: ObjStore>(
  seq: &mut u64,
  global_cursor: &Option<ListCursor>,
  persisted_global_cursor: &mut Option<String>,
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  state_dirty: &mut bool,
  global_dirty: &mut bool,
) {
  if !*state_dirty && !*global_dirty {
    return;
  }
  let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
  let mut dirty_pids: Vec<PartitionId> = partitions
    .iter()
    .filter(|(_, p)| p.dirty && !p.drive_li.is_empty())
    .map(|(&pid, _)| pid)
    .collect();
  dirty_pids.sort_unstable();

  let mut cursor_target_pid: Option<PartitionId> = None;
  for pid in dirty_pids {
    let Some(pkey) = part_state_key(pid) else {
      continue;
    };
    let Some(part) = partitions.get_mut(&pid) else {
      continue;
    };
    let snapshot = (
      part.last_key.clone(),
      part.degraded,
      encode_inflight(part.inflight.as_ref()),
      encode_pending_orphans(&part.pending_orphans),
    );
    let is_empty_default =
      snapshot.0.is_none() && !snapshot.1 && snapshot.2.is_none() && snapshot.3.is_empty();
    if part.persisted.as_ref() == Some(&snapshot) || (part.persisted.is_none() && is_empty_default)
    {
      // Skip writing unchanged snapshots or clean default state that was never persisted.
      part.dirty = false;
      continue;
    }
    *seq = seq.saturating_add(1);
    let encoded = encode_part_state(&(
      *seq,
      pid,
      snapshot.0.clone(),
      snapshot.1,
      snapshot.2.clone(),
      snapshot.3.clone(),
    ));
    let mut wrote_part = false;
    for drv in &part.drive_li {
      wrote_part |= drv.put(&pkey, &encoded, cond.clone()).await.is_ok();
    }
    if wrote_part {
      part.dirty = false;
      part.persisted = Some(snapshot);
      cursor_target_pid = Some(pid);
    }
  }

  let mut wrote_global = false;
  let cursor = global_cursor.as_ref().map(|c| c.as_str().to_owned());
  let need_global_write = match (&cursor, &*persisted_global_cursor) {
    (None, None) => false,
    (Some(cur), Some(prev)) if cur == prev && cursor_target_pid.is_none() => false,
    _ => *global_dirty || (cursor.is_some() && cursor_target_pid.is_some()),
  };
  if need_global_write {
    let target_pid = cursor_target_pid.or_else(|| {
      partitions
        .iter()
        .filter(|(_, p)| !p.drive_li.is_empty())
        .map(|(&pid, _)| pid)
        .min()
    });
    if let (Some(skey), Some(tpid)) = (ObjKey::parse(SCRUB_STATE_KEY).ok(), target_pid)
      && let Some(part) = partitions.get(&tpid)
    {
      *seq = seq.saturating_add(1);
      let encoded = encode_scrub_state(&(*seq, cursor.clone(), Vec::new()));
      for drv in &part.drive_li {
        wrote_global |= drv.put(&skey, &encoded, cond.clone()).await.is_ok();
      }
      if wrote_global {
        *persisted_global_cursor = cursor;
        *global_dirty = false;
      }
    }
  } else {
    *global_dirty = false;
  }

  if !*global_dirty
    && partitions
      .values()
      .all(|p| !p.dirty || p.drive_li.is_empty())
  {
    *state_dirty = false;
  }
}

pub(super) fn prev_cursor_before(key: &str) -> Option<String> {
  let mut prev = key.to_owned();
  prev.pop();
  (!prev.is_empty()).then_some(prev)
}

pub(super) fn record_deferred_overflow<B>(
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  pid: PartitionId,
  key: &str,
  state_dirty: &mut bool,
) {
  let part = partitions.entry(pid).or_default();
  part.degraded = true;
  part.dirty = true;
  if part.last_key.as_deref().is_none_or(|lk| lk >= key) {
    part.last_key = prev_cursor_before(key);
  }
  *state_dirty = true;
}

pub(super) fn enqueue_deferred_key(
  deferred: &mut VecDeque<DeferredKey>,
  deferred_keys: &mut HashSet<Box<str>>,
  key: ObjKey,
  pid: Option<PartitionId>,
  att: u32,
  imm: bool,
) -> bool {
  let raw: Box<str> = key.as_str().into();
  if deferred_keys.contains(&raw) {
    return true;
  }
  if deferred.len() >= DEFAULT_DEFERRED_CAP {
    return false;
  }
  let delay = if imm {
    Duration::ZERO
  } else {
    retry_backoff(att)
  };
  deferred_keys.insert(raw);
  deferred.push_back((key, pid, att + u32::from(!imm), Instant::now() + delay));
  true
}

pub(super) fn clear_inflight_obj<B>(
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  state_dirty: &mut bool,
  key: &ObjKey,
  pid: PartitionId,
) {
  if let Some(part) = partitions.get_mut(&pid)
    && part.inflight.as_ref().is_some_and(|inf| inf.key == *key)
  {
    part.inflight = None;
    part.dirty = true;
    *state_dirty = true;
  }
}

pub(super) fn upsert_inflight_obj<B>(
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  state_dirty: &mut bool,
  key: &ObjKey,
  pid: PartitionId,
  (generation, cursor, delay): (u64, ObjHealCursor, Duration),
) {
  let part = partitions.entry(pid).or_default();
  let prev_att = part
    .inflight
    .as_ref()
    .filter(|i| i.key == *key)
    .map_or(0, |i| i.attempts);
  if part.inflight.as_ref().is_none_or(|i| i.key == *key) {
    let attempts = if delay.is_zero() {
      prev_att
    } else {
      prev_att.saturating_add(1)
    };
    part.inflight = Some(InflightObj {
      key: key.clone(),
      generation,
      cursor,
      attempts,
      retry_at: Instant::now() + delay,
    });
    part.dirty = true;
    *state_dirty = true;
  }
}
