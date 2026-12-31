//! Persisted partitioned scrub state, checkpoints, and deferred repair helpers (`SY1_43`).

use core::{cmp::Reverse, time::Duration};
use std::{collections::VecDeque, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_heal::{HealCheckpoint, ObjHealCursor};
use anydb_obj_pool::PoolCluster;
use anydb_spi_obj::{
  CodecKind, ListCursor, ListPageReq, ObjKey, ObjStore, ObjStreamStore, PutCond,
};
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, join_wave, select};
use ihash::{HashMap, HashSet};
use log::warn;

pub(super) const DEFAULT_DEFERRED_CAP: usize = 4096;
pub(super) const RESOLVE_CONCURRENCY: usize = 32;
const STARTUP_LIST_LIMIT: usize = 256;
pub(super) const MIN_RETRY_BACKOFF: Duration = Duration::from_millis(10);
pub(super) const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5);
pub(super) const SCRUB_STATE_KEY: &str = "sys/heal/scrub_cursor/v1";
pub(super) const SCRUB_STATE_PREFIX: &str = "sys/heal/";
const SCRUB_MAGIC: [u8; 4] = *b"HSCR";
const SCRUB_VERSION: u16 = 1;
const PART_MAGIC: [u8; 4] = *b"HPRT";
const PART_VERSION: u16 = 1;

pub(super) type PartitionId = (u32, u32);
pub(super) type RepairEntry = (Option<PartitionId>, u32, ObjKey);
pub(super) type PersistedCkpt = (String, u64, u64, u64);
pub(super) type PartFingerprint = (Option<String>, bool, Option<PersistedCkpt>);
pub(super) type PersistedPart = (u32, u32, Option<String>, bool, Option<PersistedCkpt>);
pub(super) type PersistedScrubState = (u64, Option<String>, Vec<PersistedPart>);
pub(super) type PersistedPartState = (
  u64,
  PartitionId,
  Option<String>,
  bool,
  Option<PersistedCkpt>,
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

pub(super) struct PartitionState<B> {
  pub(super) last_key: Option<String>,
  pub(super) degraded: bool,
  pub(super) dirty: bool,
  pub(super) inflight: Option<InflightObj>,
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

pub(super) fn apply_persisted_part_snapshot<B>(
  seq: &mut u64,
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
  (st_seq, pid, last_key, degraded, ckpt): PersistedPartState,
) {
  *seq = (*seq).max(st_seq);
  let inf = decode_inflight_ckpt(ckpt);
  let entry = partitions.entry(pid).or_default();
  entry.last_key = last_key;
  entry.degraded |= degraded;
  entry.inflight = entry.inflight.take().or(inf);
}

pub(super) async fn load_persisted_snapshots<B: ObjStore + Clone, M: ObjStore + Clone>(
  pool: &PoolCluster<B, M>,
  stop: &Shutdown,
  probed_drives: &mut HashSet<PartitionId>,
  partitions: &mut HashMap<PartitionId, PartitionState<B>>,
) -> (Vec<PersistedScrubState>, Vec<PersistedPartState>) {
  let mut after: Option<ListCursor> = None;
  let mut collected_global = Vec::new();
  let mut collected_parts = Vec::new();
  loop {
    let req = ListPageReq {
      prefix: "".into(),
      start_after: after.clone(),
      limit: STARTUP_LIST_LIMIT,
    };
    let Either::Right(Ok(page)) = select(stop.wait(), pool.list_page_ec(&req)).await else {
      break;
    };
    let probe_keys: Vec<ObjKey> = page
      .item_li
      .iter()
      .filter(|meta| !meta.key.as_str().starts_with(SCRUB_STATE_PREFIX))
      .map(|meta| meta.key.clone())
      .collect();
    if !probe_keys.is_empty() {
      let Either::Right(pids) = select(
        stop.wait(),
        join_wave(
          probe_keys
            .iter()
            .map(|key| resolve_key_partition(pool, key)),
          RESOLVE_CONCURRENCY,
        ),
      )
      .await
      else {
        break;
      };
      for (key, pid) in probe_keys.into_iter().zip(pids) {
        if stop.hit() {
          break;
        }
        if probed_drives.contains(&pid) {
          continue;
        }
        let plan = match select(stop.wait(), pool.inspect_ec_heal_plan(&key)).await {
          Either::Left(()) => break,
          Either::Right(Ok(Some(plan))) => plan,
          Either::Right(_) => continue,
        };
        probed_drives.insert(pid);
        record_partition_drives(partitions, pid, &plan.drive_li);
        if let Some(st) = read_scrub_state(&plan.drive_li).await {
          collected_global.push(st);
        }
        if let Some(pst) = read_part_state(pid, &plan.drive_li).await {
          collected_parts.push(pst);
        }
      }
    }
    if stop.hit() || !page.truncated || page.next_cursor.is_none() {
      break;
    }
    after = page.next_cursor;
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
    );
    if part.persisted.as_ref() == Some(&snapshot) {
      // The persisted content is already up to date; avoid rewriting clean partitions.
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
  if *global_dirty || cursor_target_pid.is_some() {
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
      let cursor = global_cursor.as_ref().map(|c| c.as_str().to_owned());
      let encoded = encode_scrub_state(&(*seq, cursor, Vec::new()));
      for drv in &part.drive_li {
        wrote_global |= drv.put(&skey, &encoded, cond.clone()).await.is_ok();
      }
      if wrote_global {
        *global_dirty = false;
      }
    }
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

impl<B, M> super::LoopState<B, M>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  pub(super) async fn scrub_catchup_page(
    &mut self,
    pid: PartitionId,
    start_after: Option<ListCursor>,
    lim: &str,
  ) -> bool {
    let limit = self.scrub_page_limit.max(1);
    let req = ListPageReq {
      prefix: "".into(),
      start_after,
      limit,
    };
    let page = match select(self.stop.wait(), self.pool.list_page_ec(&req)).await {
      Either::Left(()) => return false,
      Either::Right(Err(err)) => {
        warn!("ec scrub catchup list_page failed: {err}");
        self.backoff_scrub();
        return false;
      }
      Either::Right(Ok(page)) => page,
    };
    if page.item_li.is_empty() {
      let part = self.partitions.entry(pid).or_default();
      (part.last_key, part.degraded, part.dirty, self.state_dirty) =
        (Some(lim.to_owned()), false, true, true);
      self.reset_scrub_batch();
      self.persist_state().await;
      return true;
    }
    let (mut hit_limit, mut last_in_bounds, mut probe_indices) =
      (!page.truncated, None, Vec::new());
    for (idx, meta) in page.item_li.iter().enumerate() {
      let kstr = meta.key.as_str();
      if kstr > lim {
        hit_limit = true;
        break;
      }
      last_in_bounds = Some(kstr.to_owned());
      if !kstr.starts_with(SCRUB_STATE_PREFIX) {
        probe_indices.push(idx);
      }
    }
    let mut targets = Vec::new();
    if !probe_indices.is_empty() {
      let Either::Right(pids) = select(
        self.stop.wait(),
        join_wave(
          probe_indices
            .iter()
            .map(|&idx| resolve_key_partition(&self.pool, &page.item_li[idx].key)),
          RESOLVE_CONCURRENCY,
        ),
      )
      .await
      else {
        self.persist_state().await;
        return false;
      };
      for (idx, kpid) in probe_indices.into_iter().zip(pids) {
        if kpid == pid {
          targets.push(idx);
        }
      }
    }
    let (mut last_done, mut saw_defer, mut interrupted) = (None, false, false);
    for idx in targets {
      if self.stop.hit() {
        interrupted = true;
        break;
      }
      let key = &page.item_li[idx].key;
      if self.is_inflight_key(Some(pid), key) {
        if !saw_defer {
          last_done = Some(key.as_str().to_owned());
        }
        saw_defer = true;
        continue;
      }
      match self.heal_key_with_pid(key, Some(pid), false).await {
        ItemOutcome::Done => {
          if !saw_defer {
            last_done = Some(key.as_str().to_owned());
          }
        }
        ItemOutcome::Defer(dpid) => {
          saw_defer = true;
          let eff = dpid.or(Some(pid));
          if !self.is_inflight_key(eff, key) && !self.enqueue_deferred(key.clone(), eff, 0, false) {
            if let Some(ref k) = last_done {
              self.advance_part_last_key(pid, k);
            }
            let part = self.partitions.entry(pid).or_default();
            (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
            self.end_exhausted_pass().await;
            return false;
          }
        }
        ItemOutcome::PausedBudget | ItemOutcome::BudgetExhausted => {
          if let Some(ref k) = last_done {
            self.advance_part_last_key(pid, k);
          }
          let part = self.partitions.entry(pid).or_default();
          (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
          self.end_exhausted_pass().await;
          return false;
        }
        ItemOutcome::Stopped => {
          interrupted = true;
          break;
        }
      }
    }
    if interrupted || self.stop.hit() {
      if let Some(ref k) = last_done {
        self.advance_part_last_key(pid, k);
      }
      let part = self.partitions.entry(pid).or_default();
      (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
      self.reset_scrub_batch();
      self.persist_state().await;
      return false;
    }
    if hit_limit {
      let part = self.partitions.entry(pid).or_default();
      (part.last_key, part.degraded, part.dirty, self.state_dirty) =
        (Some(lim.to_owned()), saw_defer, true, true);
      self.reset_scrub_batch();
    } else {
      let next_cur = page
        .next_cursor
        .as_ref()
        .map(|c| c.as_str().to_owned())
        .or(last_in_bounds)
        .filter(|k| k.as_str() <= lim);
      if let Some(ref k) = next_cur {
        self.advance_part_last_key(pid, k);
      }
      let part = self.partitions.entry(pid).or_default();
      (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
      if saw_defer || !page.truncated {
        self.reset_scrub_batch();
      } else {
        self.grow_scrub_batch();
      }
    }
    self.persist_state().await;
    true
  }
}
