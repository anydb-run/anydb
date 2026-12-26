//! Persistent per-scope orphan SST first-seen tracker with fair cross-scope capacity control.

use std::{collections::BTreeSet, rc::Rc};

use anydb_kv_compact_spi::map_obj_err;
use anydb_kv_format::crc32c;
use anydb_spi_compact::{CompactResult, SstId};
use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};

const GC_PENDING_MAGIC: [u8; 4] = *b"AGCP";

type PersistedScopeEntries = (Vec<(u64, u64)>, u64);
type PreparedCandidates = (Vec<(SstId, u64)>, usize);

#[derive(Debug, Clone, Default)]
struct ScopeTrackState {
  first_seen_by_sst: HashMap<SstId, u64>,
  ordered: BTreeSet<(u64, u64)>,
}

impl ScopeTrackState {
  fn len(&self) -> usize {
    self.first_seen_by_sst.len()
  }

  fn is_empty(&self) -> bool {
    self.first_seen_by_sst.is_empty()
  }

  fn get(&self, id: SstId) -> Option<u64> {
    self.first_seen_by_sst.get(&id).copied()
  }

  fn insert(&mut self, id: SstId, first_seen_ms: u64) {
    if let Some(prev) = self.first_seen_by_sst.insert(id, first_seen_ms) {
      self.ordered.remove(&(prev, id.0));
    }
    self.ordered.insert((first_seen_ms, id.0));
  }

  fn remove(&mut self, id: SstId) -> bool {
    let Some(ts) = self.first_seen_by_sst.remove(&id) else {
      return false;
    };
    self.ordered.remove(&(ts, id.0));
    true
  }

  fn evict_newest(&mut self) -> bool {
    let Some((_ts, raw_id)) = self.ordered.pop_last() else {
      return false;
    };
    self.first_seen_by_sst.remove(&SstId(raw_id));
    true
  }

  fn retain_present(
    &mut self,
    present_set: &HashSet<SstId>,
    safe_sst_cutoff: u64,
    protected: &HashSet<SstId>,
  ) -> usize {
    let mut pruned = 0_usize;
    let ordered = &mut self.ordered;
    self.first_seen_by_sst.retain(|&id, &mut ts| {
      let keep = present_set.contains(&id) && id.0 < safe_sst_cutoff && !protected.contains(&id);
      if !keep {
        ordered.remove(&(ts, id.0));
        pruned = pruned.saturating_add(1);
      }
      keep
    });
    pruned
  }
}

/// Persistent per-scope orphan SST grace tracker with optional bounded-quota fair eviction.
///
/// Default instances track all unreferenced orphans without a 65,536 entry cutoff and persist
/// per-scope observation timestamps at `compactions/<scope>/gc_pending.acmp` across restarts.
#[derive(Debug, Clone)]
pub struct ScopeGcTracker {
  max_entries: usize,
  scope_quota: usize,
  scopes: HashMap<Rc<str>, ScopeTrackState>,
  by_len: BTreeSet<(usize, Rc<str>)>,
  hydrated_scopes: HashSet<Rc<str>>,
  persisted_digests: HashMap<Rc<str>, u64>,
  total_entries: usize,
  saturated_cnt: usize,
  evicted_cnt: usize,
}

impl Default for ScopeGcTracker {
  fn default() -> Self {
    Self::new(usize::MAX)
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
      persisted_digests: HashMap::new(),
      total_entries: 0,
      saturated_cnt: 0,
      evicted_cnt: 0,
    }
  }

  /// Caps the maximum number of tracked entries retained by any single scope.
  #[must_use]
  pub fn with_scope_quota(mut self, scope_quota: usize) -> Self {
    self.scope_quota = scope_quota.min(self.max_entries);
    self
  }

  /// Returns the current number of tracked unreferenced `(scope, SstId)` timestamps.
  #[must_use]
  pub fn tracked_cnt(&self) -> usize {
    self.total_entries
  }

  /// Returns the number of tracked unreferenced SST timestamps currently held for `scope`.
  #[must_use]
  pub fn scope_tracked_cnt(&self, scope: &str) -> usize {
    self.scopes.get(scope).map_or(0, ScopeTrackState::len)
  }

  /// Returns cumulative unreferenced candidate observations skipped due to quota saturation.
  #[must_use]
  pub fn saturated_cnt(&self) -> usize {
    self.saturated_cnt
  }

  /// Returns cumulative entries evicted from bloated donor scopes for cross-scope fairness.
  #[must_use]
  pub fn evicted_cnt(&self) -> usize {
    self.evicted_cnt
  }

  /// Returns `true` when the global tracked entry count has reached `max_entries`.
  #[must_use]
  pub fn is_saturated(&self) -> bool {
    self.max_entries == 0 || self.total_entries >= self.max_entries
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
      .persisted_digests
      .retain(|s, _| active.contains(s.as_ref()));
    self.total_entries = self.total_entries.saturating_sub(removed);
  }

  pub(crate) fn clear_scope(&mut self, scope: &str) {
    if let Some((key, state)) = self.scopes.remove_entry(scope) {
      self.by_len.remove(&(state.len(), key));
      self.total_entries = self.total_entries.saturating_sub(state.len());
    }
    self.hydrated_scopes.remove(scope);
    self.persisted_digests.remove(scope);
  }

  pub(crate) fn has_persisted_file(&self, scope: &str) -> bool {
    self.persisted_digests.contains_key(scope)
  }

  pub(crate) fn is_hydrated(&self, scope: &str) -> bool {
    self.hydrated_scopes.contains(scope)
  }

  pub(crate) fn hydrate_scope(&mut self, scope: &str, persisted: Option<PersistedScopeEntries>) {
    let scope_key: Rc<str> = Rc::from(scope);
    self.hydrated_scopes.insert(Rc::clone(&scope_key));
    let Some((entries, digest)) = persisted else {
      self.persisted_digests.remove(scope);
      return;
    };
    self.persisted_digests.insert(Rc::clone(&scope_key), digest);
    if entries.is_empty() {
      return;
    }
    let cap = self.scope_quota.min(self.max_entries);
    let mut state = self.scopes.remove(scope).unwrap_or_default();
    if !state.is_empty() {
      self.by_len.remove(&(state.len(), Rc::clone(&scope_key)));
    }
    for (raw_id, first_seen_ms) in entries {
      if state.len() >= cap || self.total_entries >= self.max_entries {
        break;
      }
      let id = SstId(raw_id);
      if state.get(id).is_none() {
        state.insert(id, first_seen_ms);
        self.total_entries = self.total_entries.saturating_add(1);
      }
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
      .map(|(&id, &ts)| (id.0, ts))
      .collect();
    out.sort_unstable_by_key(|&(id, _)| id);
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

  pub(crate) fn prepare_candidates(
    &mut self,
    scope: &str,
    candidate_ids: &[SstId],
    protected: &HashSet<SstId>,
    safe_sst_cutoff: u64,
    now_ms: u64,
  ) -> PreparedCandidates {
    let present_set: HashSet<SstId> = candidate_ids.iter().copied().collect();

    // Detach `scope` from `scopes` and `by_len` so `by_len` only indexes other scopes
    // when selecting a donor during fair cross-scope eviction.
    let (scope_key, mut scope_state) = match self.scopes.remove_entry(scope) {
      Some((key, mut state)) => {
        self.by_len.remove(&(state.len(), Rc::clone(&key)));
        let pruned = state.retain_present(&present_set, safe_sst_cutoff, protected);
        self.total_entries = self.total_entries.saturating_sub(pruned);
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
      if let Some(first_seen) = scope_state.get(id) {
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
          scope_state.insert(id, now_ms);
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

fn encode_gc_pending(entries: &[(u64, u64)]) -> Vec<u8> {
  let body = icode::encode(entries);
  let sum = crc32c(&body);
  let mut out = Vec::with_capacity(8 + body.len());
  out.extend_from_slice(&GC_PENDING_MAGIC);
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(&body);
  out
}

fn decode_gc_pending(raw: &[u8]) -> Option<Vec<(u64, u64)>> {
  if raw.len() < 8 || raw[0..4] != GC_PENDING_MAGIC {
    return None;
  }
  let expected = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
  let body = &raw[8..];
  if crc32c(body) != expected {
    return None;
  }
  icode::decode(body).ok()
}

pub(crate) async fn load_gc_pending<O: ObjStore>(
  obj: &O,
  scope: &str,
) -> CompactResult<Option<(Vec<(u64, u64)>, u64)>> {
  let key = gc_pending_key(scope)?;
  match obj.get(&key).await {
    Ok(raw) => Ok(decode_gc_pending(&raw.data).map(|entries| (entries, hash64(&raw.data)))),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(map_obj_err(err)),
  }
}

pub(crate) async fn sync_gc_pending<O: ObjStore>(
  obj: &O,
  scope: &str,
  tracker: &mut ScopeGcTracker,
) -> CompactResult<()> {
  let entries = tracker.export_scope_entries(scope);
  let key = gc_pending_key(scope)?;
  if entries.is_empty() {
    if tracker.persisted_digests.remove(scope).is_some() {
      let _ = obj
        .delete(&key, DeleteCond::any())
        .await
        .map_err(map_obj_err)?;
    }
    return Ok(());
  }
  let bytes = encode_gc_pending(&entries);
  let digest = hash64(&bytes);
  if tracker.persisted_digests.get(scope).copied() == Some(digest) {
    return Ok(());
  }
  let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
  let _ = obj.put(&key, &bytes, cond).await.map_err(map_obj_err)?;
  tracker.persisted_digests.insert(Rc::from(scope), digest);
  Ok(())
}
