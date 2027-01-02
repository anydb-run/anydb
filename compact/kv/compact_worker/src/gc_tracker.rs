//! Persistent per-scope orphan SST first-seen tracker with fair cross-scope capacity control.

use std::{collections::BTreeSet, rc::Rc};

use anydb_kv_compact_spi::map_obj_err;
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::usage_acc::{read_le, read_u32_le};

const GC_PENDING_MAGIC: [u8; 4] = *b"AGCP";

const GC_PENDING_MAX_BYTES: usize = 256 * 1024;
const GC_PENDING_HDR_LEN: usize = 12;
const GC_PENDING_ENTRY_LEN: usize = 16;
const GC_PENDING_MAX_ENTRIES: usize =
  (GC_PENDING_MAX_BYTES - GC_PENDING_HDR_LEN) / GC_PENDING_ENTRY_LEN;
pub(crate) const DEFAULT_GC_MAX_ENTRIES: usize = 65_536;
pub(crate) const DEFAULT_GC_SCOPE_QUOTA: usize = 4_096;

type PreparedCandidates = (Vec<(SstId, u64)>, usize);

#[derive(Debug, Clone, Copy)]
pub(crate) struct PagePrepareCtx<'a> {
  pub(crate) protected: &'a HashSet<SstId>,
  pub(crate) safe_sst_cutoff: u64,
  pub(crate) now_ms: u64,
  pub(crate) scan_gen: u64,
}

#[derive(Debug, Clone, Copy)]
struct ScopeTrackEntry {
  first_seen_ms: u64,
  scan_gen: u64,
}

#[derive(Debug, Clone, Default)]
struct ScopeTrackState {
  first_seen_by_sst: HashMap<SstId, ScopeTrackEntry>,
  ordered: BTreeSet<(u64, u64)>,
  dirty_gen: u64,
}

impl ScopeTrackState {
  fn bump_dirty(&mut self) {
    self.dirty_gen = self.dirty_gen.wrapping_add(1);
    if self.dirty_gen == 0 {
      self.dirty_gen = 1;
    }
  }

  fn len(&self) -> usize {
    self.first_seen_by_sst.len()
  }

  fn is_empty(&self) -> bool {
    self.first_seen_by_sst.is_empty()
  }

  fn get(&self, id: SstId) -> Option<u64> {
    self
      .first_seen_by_sst
      .get(&id)
      .map(|entry| entry.first_seen_ms)
  }

  fn touch(&mut self, id: SstId, scan_gen: u64) -> Option<u64> {
    let entry = self.first_seen_by_sst.get_mut(&id)?;
    entry.scan_gen = scan_gen;
    Some(entry.first_seen_ms)
  }

  fn insert(&mut self, id: SstId, first_seen_ms: u64, scan_gen: u64) {
    let entry = ScopeTrackEntry {
      first_seen_ms,
      scan_gen,
    };
    let mut changed = true;
    if let Some(prev) = self.first_seen_by_sst.insert(id, entry) {
      if prev.first_seen_ms == first_seen_ms {
        changed = false;
      } else {
        self.ordered.remove(&(prev.first_seen_ms, id.0));
      }
    }
    if changed {
      self.ordered.insert((first_seen_ms, id.0));
      self.bump_dirty();
    }
  }

  fn remove(&mut self, id: SstId) -> bool {
    let Some(entry) = self.first_seen_by_sst.remove(&id) else {
      return false;
    };
    self.ordered.remove(&(entry.first_seen_ms, id.0));
    self.bump_dirty();
    true
  }

  fn evict_newest(&mut self) -> bool {
    let Some((_ts, raw_id)) = self.ordered.pop_last() else {
      return false;
    };
    self.first_seen_by_sst.remove(&SstId(raw_id));
    self.bump_dirty();
    true
  }

  fn retain_gen(&mut self, scan_gen: u64) -> usize {
    let mut pruned = 0_usize;
    let ordered = &mut self.ordered;
    self.first_seen_by_sst.retain(|&id, entry| {
      let keep = entry.scan_gen == scan_gen;
      if !keep {
        ordered.remove(&(entry.first_seen_ms, id.0));
        pruned = pruned.saturating_add(1);
      }
      keep
    });
    if pruned > 0 {
      self.bump_dirty();
    }
    pruned
  }
}

/// Persistent per-scope orphan SST grace tracker with bounded global and per-scope capacity.
///
/// Instances retain at most `max_entries` `(scope, SstId)` timestamps across all scopes and at
/// most `scope_quota` timestamps per scope, persisting the oldest bounded batch of per-scope
/// observation timestamps at `compactions/<scope>/gc_pending.acmp` across restarts.
#[derive(Debug, Clone)]
pub struct ScopeGcTracker {
  max_entries: usize,
  scope_quota: usize,
  scopes: HashMap<Rc<str>, ScopeTrackState>,
  by_len: BTreeSet<(usize, Rc<str>)>,
  hydrated_scopes: HashSet<Rc<str>>,
  persisted_gens: HashMap<Rc<str>, u64>,
  total_entries: usize,
  saturated_cnt: usize,
  evicted_cnt: usize,
  scan_gen: u64,
}

impl Default for ScopeGcTracker {
  fn default() -> Self {
    Self::new(DEFAULT_GC_MAX_ENTRIES).with_scope_quota(DEFAULT_GC_SCOPE_QUOTA)
  }
}

impl ScopeGcTracker {
  /// Creates an orphan tracker retaining at most `max_entries` `(scope, SstId)` timestamps.
  #[must_use]
  pub fn new(max_entries: usize) -> Self {
    Self {
      max_entries,
      scope_quota: max_entries,
      scopes: HashMap::new(),
      by_len: BTreeSet::new(),
      hydrated_scopes: HashSet::new(),
      persisted_gens: HashMap::new(),
      total_entries: 0,
      saturated_cnt: 0,
      evicted_cnt: 0,
      scan_gen: 0,
    }
  }

  /// Caps the maximum number of tracked entries retained by any single scope.
  #[must_use]
  pub fn with_scope_quota(mut self, scope_quota: usize) -> Self {
    self.scope_quota = scope_quota.min(self.max_entries);
    self
  }

  /// Returns the global tracked-entry capacity.
  #[must_use]
  pub fn max_entries(&self) -> usize {
    self.max_entries
  }

  /// Returns the effective per-scope tracked-entry quota.
  #[must_use]
  pub fn scope_quota(&self) -> usize {
    self.scope_quota
  }

  /// Returns the total number of tracked `(scope, SstId)` entries currently retained.
  #[must_use]
  pub fn tracked_cnt(&self) -> usize {
    self.total_entries
  }

  /// Returns the number of tracked entries currently retained for `scope`.
  #[must_use]
  pub fn scope_tracked_cnt(&self, scope: &str) -> usize {
    self.scopes.get(scope).map_or(0, |state| state.len())
  }

  /// Returns cumulative entries evicted from bloated donor scopes for cross-scope fairness.
  #[must_use]
  pub fn evicted_cnt(&self) -> usize {
    self.evicted_cnt
  }

  /// Advances and returns the per-scan generation used to prune entries absent from a full scan.
  pub(crate) fn begin_scope_scan(&mut self) -> u64 {
    self.scan_gen = self.scan_gen.wrapping_add(1);
    if self.scan_gen == 0 {
      self.scan_gen = 1;
    }
    self.scan_gen
  }

  /// Drops tracked state for scopes absent from `active_scopes`.
  pub fn retain_scopes(&mut self, active_scopes: &[String]) {
    let active: HashSet<&str> = active_scopes.iter().map(String::as_str).collect();
    let mut removed = 0_usize;
    let by_len = &mut self.by_len;
    self.scopes.retain(|scope, state| {
      if active.contains(scope.as_ref()) {
        true
      } else {
        by_len.remove(&(state.len(), Rc::clone(scope)));
        removed = removed.saturating_add(state.len());
        false
      }
    });
    self.hydrated_scopes.retain(|s| active.contains(s.as_ref()));
    self
      .persisted_gens
      .retain(|s, _| active.contains(s.as_ref()));
    self.total_entries = self.total_entries.saturating_sub(removed);
  }

  pub(crate) fn clear_scope(&mut self, scope: &str) {
    if let Some((key, state)) = self.scopes.remove_entry(scope) {
      self.by_len.remove(&(state.len(), key));
      self.total_entries = self.total_entries.saturating_sub(state.len());
    }
    self.hydrated_scopes.remove(scope);
    self.persisted_gens.remove(scope);
  }

  pub(crate) fn has_persisted_file(&self, scope: &str) -> bool {
    self.persisted_gens.contains_key(scope)
  }

  pub(crate) fn scope_dirty_gen(&self, scope: &str) -> u64 {
    self.scopes.get(scope).map_or(0, |state| state.dirty_gen)
  }

  pub(crate) fn is_hydrated(&self, scope: &str) -> bool {
    self.hydrated_scopes.contains(scope)
  }

  pub(crate) fn hydrate_scope(&mut self, scope: &str, persisted: Option<Vec<(u64, u64)>>) {
    let scope_key: Rc<str> = Rc::from(scope);
    self.hydrated_scopes.insert(Rc::clone(&scope_key));
    let Some(entries) = persisted else {
      self.persisted_gens.remove(scope);
      return;
    };
    if entries.is_empty() {
      self.persisted_gens.insert(scope_key, 0);
      return;
    }
    let cap = self.scope_quota.min(self.max_entries);
    let mut state = self.scopes.remove(scope).unwrap_or_default();
    let had_existing = !state.is_empty();
    if had_existing {
      self.by_len.remove(&(state.len(), Rc::clone(&scope_key)));
    }
    let mut skipped = false;
    for (raw_id, first_seen_ms) in entries {
      if state.len() >= cap || self.total_entries >= self.max_entries {
        skipped = true;
        break;
      }
      let id = SstId(raw_id);
      if state.get(id).is_none() {
        state.insert(id, first_seen_ms, 0);
        self.total_entries = self.total_entries.saturating_add(1);
      }
    }
    if !had_existing && !skipped && !state.is_empty() {
      self
        .persisted_gens
        .insert(Rc::clone(&scope_key), state.dirty_gen);
    } else {
      // Truncated or merged hydrate differs from disk; force next sync to persist exact set.
      state.bump_dirty();
      self.persisted_gens.insert(Rc::clone(&scope_key), 0);
    }
    if !state.is_empty() {
      self.by_len.insert((state.len(), Rc::clone(&scope_key)));
      self.scopes.insert(scope_key, state);
    }
  }

  fn export_scope_entries(&self, scope: &str) -> Vec<(u64, u64)> {
    let Some(state) = self.scopes.get(scope) else {
      return Vec::new();
    };
    let mut out: Vec<(u64, u64)> = state
      .first_seen_by_sst
      .iter()
      .map(|(&id, entry)| (id.0, entry.first_seen_ms))
      .collect();
    out.sort_unstable_by_key(|&(id, ts)| (ts, id));
    out
  }

  fn evict_from_largest_other_scope(&mut self, requester_len: usize) -> bool {
    let Some((donor_len, _)) = self.by_len.last() else {
      return false;
    };
    if *donor_len <= requester_len.saturating_add(1) {
      return false;
    }
    let Some((_donor_len, donor_key)) = self.by_len.pop_last() else {
      return false;
    };
    let Some(donor_state) = self.scopes.get_mut(&donor_key) else {
      return false;
    };
    if !donor_state.evict_newest() {
      return false;
    }
    self.total_entries = self.total_entries.saturating_sub(1);
    self.evicted_cnt = self.evicted_cnt.saturating_add(1);
    let new_len = donor_state.len();
    if new_len == 0 {
      self.scopes.remove(&donor_key);
    } else {
      self.by_len.insert((new_len, donor_key));
    }
    true
  }

  pub(crate) fn prepare_page(
    &mut self,
    scope: &str,
    candidate_ids: &[SstId],
    ctx: PagePrepareCtx<'_>,
  ) -> PreparedCandidates {
    let PagePrepareCtx {
      protected,
      safe_sst_cutoff,
      now_ms,
      scan_gen,
    } = ctx;
    // Detach `scope` from `scopes` and `by_len` so `by_len` only indexes other scopes
    // when selecting a donor during fair cross-scope eviction.
    let (scope_key, mut scope_state) = match self.scopes.remove_entry(scope) {
      Some((key, state)) => {
        self.by_len.remove(&(state.len(), Rc::clone(&key)));
        (key, state)
      }
      None => (Rc::from(scope), ScopeTrackState::default()),
    };

    let effective_scope_cap = self.scope_quota.min(self.max_entries);
    let mut sweep_saturated = 0_usize;
    let mut out = Vec::with_capacity(candidate_ids.len());

    for &id in candidate_ids {
      if id.0 >= safe_sst_cutoff || protected.contains(&id) {
        out.push((id, now_ms));
        continue;
      }
      if let Some(first_seen) = scope_state.touch(id, scan_gen) {
        out.push((id, first_seen));
        continue;
      }
      let current_len = scope_state.len();
      if current_len < effective_scope_cap {
        let has_slot = if self.total_entries < self.max_entries {
          true
        } else {
          self.evict_from_largest_other_scope(current_len)
        };
        if has_slot {
          scope_state.insert(id, now_ms, scan_gen);
          self.total_entries = self.total_entries.saturating_add(1);
        } else {
          sweep_saturated = sweep_saturated.saturating_add(1);
          self.saturated_cnt = self.saturated_cnt.saturating_add(1);
        }
      } else {
        sweep_saturated = sweep_saturated.saturating_add(1);
        self.saturated_cnt = self.saturated_cnt.saturating_add(1);
      }
      out.push((id, now_ms));
    }

    if !scope_state.is_empty() {
      let len = scope_state.len();
      self.by_len.insert((len, Rc::clone(&scope_key)));
      self.scopes.insert(scope_key, scope_state);
    }

    (out, sweep_saturated)
  }

  /// Prunes tracked entries not observed in the completed scan generation for `scope`.
  pub(crate) fn finish_scope_scan(&mut self, scope: &str, scan_gen: u64) {
    let Some((key, mut state)) = self.scopes.remove_entry(scope) else {
      return;
    };
    self.by_len.remove(&(state.len(), Rc::clone(&key)));
    let pruned = state.retain_gen(scan_gen);
    self.total_entries = self.total_entries.saturating_sub(pruned);
    if !state.is_empty() {
      let len = state.len();
      self.by_len.insert((len, Rc::clone(&key)));
      self.scopes.insert(key, state);
    }
  }

  pub(crate) fn mark_deleted(&mut self, scope: &str, deleted_li: &[SstId]) {
    let Some((key, mut state)) = self.scopes.remove_entry(scope) else {
      return;
    };
    self.by_len.remove(&(state.len(), Rc::clone(&key)));
    for &id in deleted_li {
      if state.remove(id) {
        self.total_entries = self.total_entries.saturating_sub(1);
      }
    }
    if !state.is_empty() {
      let len = state.len();
      self.by_len.insert((len, Rc::clone(&key)));
      self.scopes.insert(key, state);
    }
  }
}

pub(crate) fn gc_pending_key(scope: &str) -> CompactResult<ObjKey> {
  ObjKey::parse(&format!("compactions/{scope}/gc_pending.acmp")).map_err(map_obj_err)
}

fn encode_gc_pending_bounded(entries: &[(u64, u64)]) -> Vec<u8> {
  let take_cnt = entries.len().min(GC_PENDING_MAX_ENTRIES);
  let body_len = 4 + take_cnt * GC_PENDING_ENTRY_LEN;
  let mut out = Vec::with_capacity(8 + body_len);
  out.extend_from_slice(&GC_PENDING_MAGIC);
  out.extend_from_slice(&0_u32.to_le_bytes());
  out.extend_from_slice(&(take_cnt as u32).to_le_bytes());
  for &(id, first_seen_ms) in &entries[..take_cnt] {
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&first_seen_ms.to_le_bytes());
  }
  let sum = crc32c(&out[8..]);
  out[4..8].copy_from_slice(&sum.to_le_bytes());
  out
}

fn decode_gc_pending(raw: &[u8]) -> CompactResult<Vec<(u64, u64)>> {
  if raw.len() < GC_PENDING_HDR_LEN || read_le::<4>(raw, 0)? != GC_PENDING_MAGIC {
    return Err(CompactErr::CorruptFormat);
  }
  let expected = read_u32_le(raw, 4)?;
  if crc32c(&raw[8..]) != expected {
    return Err(CompactErr::CorruptFormat);
  }
  let cnt = read_u32_le(raw, 8)? as usize;
  let expected_len = cnt
    .checked_mul(GC_PENDING_ENTRY_LEN)
    .and_then(|n| n.checked_add(GC_PENDING_HDR_LEN))
    .ok_or(CompactErr::CorruptFormat)?;
  if raw.len() != expected_len {
    return Err(CompactErr::CorruptFormat);
  }
  let mut out = Vec::with_capacity(cnt);
  for idx in 0..cnt {
    let off = GC_PENDING_HDR_LEN + idx * GC_PENDING_ENTRY_LEN;
    let id = u64::from_le_bytes(read_le::<8>(raw, off)?);
    let ts = u64::from_le_bytes(read_le::<8>(raw, off + 8)?);
    out.push((id, ts));
  }
  Ok(out)
}

pub(crate) async fn load_gc_pending<O: ObjStore>(
  obj: &O,
  scope: &str,
) -> CompactResult<Option<Vec<(u64, u64)>>> {
  let key = gc_pending_key(scope)?;
  match obj.get(&key).await {
    Ok(raw) => Ok(Some(decode_gc_pending(&raw.data)?)),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(map_obj_err(err)),
  }
}

pub(crate) async fn sync_gc_pending<O: ObjStore>(
  obj: &O,
  scope: &str,
  fence_scope: &str,
  compactor_epoch: Epoch,
  tracker: &mut ScopeGcTracker,
) -> CompactResult<()> {
  let entries = tracker.export_scope_entries(scope);
  let key = gc_pending_key(scope)?;
  if entries.is_empty() {
    if tracker.persisted_gens.contains_key(scope) {
      let _ = obj
        .delete(&key, DeleteCond::fence(fence_scope, compactor_epoch))
        .await
        .map_err(map_obj_err)?;
      tracker.persisted_gens.remove(scope);
    }
    return Ok(());
  }
  let dirty_gen = tracker.scope_dirty_gen(scope);
  if tracker.persisted_gens.get(scope).copied() == Some(dirty_gen) {
    return Ok(());
  }
  let bytes = encode_gc_pending_bounded(&entries);
  let cond = PutCond::fence(fence_scope, compactor_epoch).with_codec(CodecKind::Raw);
  let _ = obj.put(&key, &bytes, cond).await.map_err(map_obj_err)?;
  tracker.persisted_gens.insert(Rc::from(scope), dirty_gen);
  Ok(())
}
