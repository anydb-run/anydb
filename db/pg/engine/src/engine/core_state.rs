//! Volatile per-core state owned by one engine core.
//!
//! The advisory-lock class bits, the dropped post-commit markers, the inbound
//! subscription registration and the live-host decision cache used to live in
//! `thread_local!` tables keyed by the engine pointer. A recycled heap address
//! could then hand one engine's advisory bits, commit markers or subscription
//! registration to the next engine allocated on the same thread. Owning the
//! state on [`EngineCtx`](super::EngineCtx) ties every entry to its engine.

use core::cell::RefCell;

use ihash::{HashMap, HashSet};

use crate::{engine::subscription::SubEngineRegistry, tier2::FuncSigKey};

/// Advisory-lock bit for session-scoped acquisitions.
pub(crate) const ADV_SESSION: u8 = 1;
/// Advisory-lock bit for transaction-scoped acquisitions.
pub(crate) const ADV_XACT: u8 = 2;
/// Maximum entries kept in the live-host decision cache of one core.
pub(crate) const LIVE_HOST_CACHE_MAX: usize = 1_024;

/// Key of one cached live-host decision for a `LANGUAGE sql` routine.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct LiveHostCacheKey {
  /// Owning org of the routine.
  pub(crate) org_id: u64,
  /// Owning database of the routine.
  pub(crate) db_id: u64,
  /// Directory epoch the decision was bound against.
  pub(crate) db_epoch: u64,
  /// Org snapshot epoch the decision was bound against.
  pub(crate) org_epoch: u64,
  /// Role the routine ran as.
  pub(crate) role_id: u64,
  /// Whether the role ran as a superuser.
  pub(crate) is_superuser: bool,
  /// Whether the role bypassed row-level security.
  pub(crate) bypass_rls: bool,
  /// Routine signature of the invoked function.
  pub(crate) sig: FuncSigKey,
  /// Effective `search_path` of the session.
  pub(crate) search_path: Vec<String>,
  /// Effective session time zone.
  pub(crate) time_zone: String,
}

/// Cached live-host decision: SQL routine body and whether it needs a live host.
type LiveHostDecision = (String, bool);

/// Bounded live-host decision cache of one core, keyed by [`LiveHostCacheKey`].
type LiveHostCacheMap = HashMap<LiveHostCacheKey, LiveHostDecision>;

/// Volatile per-core state of one engine.
#[derive(Default)]
pub(crate) struct CoreState {
  /// Sessions holding at least one advisory lock (`ADV_SESSION` | `ADV_XACT`).
  advisory: RefCell<HashMap<u64, u8>>,
  /// Sessions whose post-commit future dropped before returning to the caller.
  post_commit_cancelled: RefCell<HashSet<u64>>,
  /// Registered inbound subscription engine handle and per-database auth.
  sub_registry: SubEngineRegistry,
  /// Bounded cache of live-host decisions for `LANGUAGE sql` routines.
  live_host: RefCell<LiveHostCacheMap>,
}

impl CoreState {
  /// Marks `bit` as held by `session`.
  pub(crate) fn mark_advisory_held(&self, session: u64, bit: u8) {
    let mut map = self.advisory.borrow_mut();
    *map.entry(session).or_insert(0) |= bit;
  }

  /// Clears one advisory class bit of `session`, dropping the entry when empty.
  pub(crate) fn clear_advisory_bit(&self, session: u64, bit: u8) {
    let mut map = self.advisory.borrow_mut();
    let empty = match map.get_mut(&session) {
      Some(bits) => {
        *bits &= !bit;
        *bits == 0
      }
      None => false,
    };
    if empty {
      map.remove(&session);
    }
  }

  /// Clears every advisory class bit of `session`.
  pub(crate) fn clear_advisory_all(&self, session: u64) {
    let mut map = self.advisory.borrow_mut();
    if !map.is_empty() {
      map.remove(&session);
    }
  }

  /// Removes every advisory class bit of `session` and reports whether any was held.
  pub(crate) fn take_advisory_all(&self, session: u64) -> bool {
    self.advisory.borrow_mut().remove(&session).is_some()
  }

  /// Advisory-lock class bits currently held by `session`.
  pub(crate) fn advisory_bits(&self, session: u64) -> Option<u8> {
    self.advisory.borrow().get(&session).copied()
  }

  /// Whether `session` currently holds a transaction-scoped advisory lock.
  pub(crate) fn has_xact_advisory(&self, session: u64) -> bool {
    self
      .advisory_bits(session)
      .is_some_and(|bits| bits & ADV_XACT != 0)
  }

  /// Marks that `session`'s post-commit future dropped before returning.
  pub(crate) fn mark_post_commit_cancelled(&self, session: u64) {
    self.post_commit_cancelled.borrow_mut().insert(session);
  }

  /// Consumes the post-commit cancellation marker of `session`.
  pub(crate) fn take_post_commit_cancelled(&self, session: u64) -> bool {
    self.post_commit_cancelled.borrow_mut().remove(&session)
  }

  /// Registered inbound subscription of this core.
  pub(crate) fn sub_registry(&self) -> &SubEngineRegistry {
    &self.sub_registry
  }

  /// Cached live-host decision of one SQL routine body.
  pub(crate) fn live_host_decision(&self, key: &LiveHostCacheKey, body: &str) -> Option<bool> {
    self
      .live_host
      .borrow()
      .get(key)
      .filter(|(cached_body, _)| cached_body == body)
      .map(|(_, needs_live)| *needs_live)
  }

  /// Records one live-host decision, evicting older epochs when the cache is full.
  pub(crate) fn store_live_host_decision(
    &self,
    key: LiveHostCacheKey,
    body: &str,
    needs_live: bool,
  ) {
    let mut cache = self.live_host.borrow_mut();
    if cache.len() >= LIVE_HOST_CACHE_MAX && !cache.contains_key(&key) {
      let org_id = key.org_id;
      let db_id = key.db_id;
      let db_epoch = key.db_epoch;
      cache.retain(|cached, _| {
        !(cached.org_id == org_id && cached.db_id == db_id && cached.db_epoch < db_epoch)
      });
      if cache.len() >= LIVE_HOST_CACHE_MAX {
        cache.clear();
      }
    }
    cache.insert(key, (body.to_owned(), needs_live));
  }

  /// Drops every entry this core held while it was live.
  pub(crate) fn clear(&self) {
    self.advisory.borrow_mut().clear();
    self.post_commit_cancelled.borrow_mut().clear();
    self.sub_registry().clear();
    self.live_host.borrow_mut().clear();
  }
}
