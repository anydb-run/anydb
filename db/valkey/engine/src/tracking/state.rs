//! Internal single-core tracking state, client lifecycle, and registration.

use core::{
  cell::{Cell, RefCell},
  mem,
  result::Result as CoreResult,
};
use std::rc::Rc;

use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  frame::TrackingInfo,
  hub::{InvalidateOutcome, KeyScope, ResourceScope, TrackingError, TrackingLimits, TrackingStats},
  parse::{CachingMode, ParsedTracking},
  queue::TrackingQueue,
};
use crate::Access;

const MAX_CLIENT_ID: u64 = i64::MAX as u64;

type RegisteredClient = (u64, Rc<RefCell<TrackingQueue>>, Rc<Notify>, Rc<Cell<bool>>);
type ScopedKeyMap = HashMap<KeyScope, HashSet<Rc<[u8]>>>;

pub(super) struct ClientEntry {
  pub(super) resource: ResourceScope,
  pub(super) scope: KeyScope,
  pub(super) access_read: bool,
  pub(super) access_prefix: Vec<u8>,
  pub(super) enabled: bool,
  pub(super) bcast: bool,
  pub(super) optin: bool,
  pub(super) optout: bool,
  pub(super) noloop: bool,
  pub(super) broken_redirect: bool,
  pub(super) caching_override: Option<bool>,
  pub(super) redirect_id: Option<u64>,
  pub(super) redirect_sources: HashSet<u64>,
  pub(super) prefixes: Vec<Vec<u8>>,
  pub(super) bcast_scope: Option<KeyScope>,
  pub(super) tracked_keys: ScopedKeyMap,
  pub(super) tracked_key_count: usize,
  pub(super) queue: Rc<RefCell<TrackingQueue>>,
  pub(super) signal: Rc<Notify>,
  pub(super) overflowed: Rc<Cell<bool>>,
}

impl ClientEntry {
  pub(super) fn should_track_current(&mut self) -> bool {
    let pending = self.caching_override.take();
    if !self.enabled || self.bcast || self.broken_redirect || !self.access_read {
      return false;
    }
    if self.optin {
      pending == Some(true)
    } else if self.optout {
      pending != Some(false)
    } else {
      true
    }
  }

  fn get_redir(&self) -> i64 {
    if !self.enabled {
      return -1;
    }
    match self.redirect_id {
      Some(id) => i64::try_from(id).unwrap_or(i64::MAX),
      None => 0,
    }
  }

  fn snapshot_info(&self) -> TrackingInfo {
    TrackingInfo {
      enabled: self.enabled,
      bcast: self.bcast,
      optin: self.optin,
      optout: self.optout,
      caching_override: self.caching_override,
      noloop: self.noloop,
      broken_redirect: self.broken_redirect,
      redirect_id: self.get_redir(),
      prefixes: self.prefixes.clone(),
    }
  }

  pub(super) fn matches_bcast_prefix(&self, key: &[u8]) -> bool {
    self.prefixes.iter().any(|prefix| key.starts_with(prefix))
  }
}

pub(super) struct ScopeTable {
  pub(super) keys: HashMap<Rc<[u8]>, HashSet<u64>>,
}

impl ScopeTable {
  pub(super) fn new() -> Self {
    Self {
      keys: HashMap::new(),
    }
  }

  pub(super) fn is_empty(&self) -> bool {
    self.keys.is_empty()
  }
}

pub(super) struct ResourceTable {
  pub(super) clients: HashSet<u64>,
}

impl ResourceTable {
  fn new() -> Self {
    Self {
      clients: HashSet::new(),
    }
  }

  fn is_empty(&self) -> bool {
    self.clients.is_empty()
  }
}

pub(super) struct Inner {
  pub(super) limits: TrackingLimits,
  pub(super) active_trackers: Rc<Cell<usize>>,
  next_id: u64,
  pub(super) clients: HashMap<u64, ClientEntry>,
  pub(super) resources: HashMap<ResourceScope, ResourceTable>,
  pub(super) scopes: HashMap<KeyScope, ScopeTable>,
  pub(super) bcast_by_scope: HashMap<KeyScope, HashSet<u64>>,
  pub(super) total_tracked_keys: usize,
}

impl Inner {
  pub(super) fn new(limits: TrackingLimits, active_trackers: Rc<Cell<usize>>) -> Self {
    Self {
      limits,
      active_trackers,
      next_id: 1,
      clients: HashMap::new(),
      resources: HashMap::new(),
      scopes: HashMap::new(),
      bcast_by_scope: HashMap::new(),
      total_tracked_keys: 0,
    }
  }

  fn check_client_limits(&self, resource: ResourceScope) -> CoreResult<(), TrackingError> {
    if self.clients.len() >= self.limits.max_clients_global {
      return Err(TrackingError::LimitExceeded);
    }
    let res_len = self
      .resources
      .get(&resource)
      .map_or(0, |table| table.clients.len());
    if res_len >= self.limits.max_clients_per_resource {
      return Err(TrackingError::LimitExceeded);
    }
    Ok(())
  }

  pub(super) fn register(
    &mut self,
    resource: ResourceScope,
    scope: KeyScope,
    access: &Access,
  ) -> CoreResult<RegisteredClient, TrackingError> {
    self.check_client_limits(resource)?;
    while self.next_id <= MAX_CLIENT_ID && self.clients.contains_key(&self.next_id) {
      self.next_id = self.next_id.saturating_add(1);
    }
    if self.next_id > MAX_CLIENT_ID {
      return Err(TrackingError::IdExhausted);
    }
    let id = self.next_id;
    let registered = self.register_with_id(id, resource, scope, access)?;
    self.next_id = id.saturating_add(1);
    Ok(registered)
  }

  pub(super) fn register_with_id(
    &mut self,
    client_id: u64,
    resource: ResourceScope,
    scope: KeyScope,
    access: &Access,
  ) -> CoreResult<RegisteredClient, TrackingError> {
    self.check_client_limits(resource)?;
    if client_id == 0 || client_id > MAX_CLIENT_ID {
      return Err(TrackingError::InvalidClientId);
    }
    if self.clients.contains_key(&client_id) {
      return Err(TrackingError::ClientIdConflict);
    }

    let queue = Rc::new(RefCell::new(TrackingQueue::new(
      self.limits.max_queue_msgs,
      self.limits.max_queue_bytes,
    )));
    let signal = Rc::new(Notify::new());
    let overflowed = Rc::new(Cell::new(false));
    let entry = ClientEntry {
      resource,
      scope,
      access_read: access.read,
      access_prefix: access.prefix.clone(),
      enabled: false,
      bcast: false,
      optin: false,
      optout: false,
      noloop: false,
      broken_redirect: false,
      caching_override: None,
      redirect_id: None,
      redirect_sources: HashSet::new(),
      prefixes: Vec::new(),
      bcast_scope: None,
      tracked_keys: HashMap::new(),
      tracked_key_count: 0,
      queue: Rc::clone(&queue),
      signal: Rc::clone(&signal),
      overflowed: Rc::clone(&overflowed),
    };
    self.clients.insert(client_id, entry);
    self
      .resources
      .entry(resource)
      .or_insert_with(ResourceTable::new)
      .clients
      .insert(client_id);
    Ok((client_id, queue, signal, overflowed))
  }

  fn dec_active(&self) {
    let current = self.active_trackers.get();
    self.active_trackers.set(current.saturating_sub(1));
  }

  fn inc_active(&self) {
    let current = self.active_trackers.get();
    self.active_trackers.set(current.saturating_add(1));
  }

  pub(super) fn remove_client_tracked_keys(&mut self, client_id: u64) {
    let Some(entry) = self.clients.get_mut(&client_id) else {
      return;
    };
    let taken = mem::take(&mut entry.tracked_keys);
    entry.tracked_key_count = 0;
    for (scope, keys) in taken {
      let mut remove_scope = false;
      if let Some(table) = self.scopes.get_mut(&scope) {
        for key in keys {
          let mut remove_key = false;
          if let Some(set) = table.keys.get_mut(&key) {
            set.remove(&client_id);
            remove_key = set.is_empty();
          }
          if remove_key {
            table.keys.remove(&key);
            self.total_tracked_keys = self.total_tracked_keys.saturating_sub(1);
          }
        }
        remove_scope = table.is_empty();
      }
      if remove_scope {
        self.scopes.remove(&scope);
      }
    }
  }

  fn remove_client_bcast(&mut self, client_id: u64) {
    let Some(entry) = self.clients.get_mut(&client_id) else {
      return;
    };
    let Some(scope) = entry.bcast_scope.take() else {
      return;
    };
    let mut remove_scope = false;
    if let Some(set) = self.bcast_by_scope.get_mut(&scope) {
      set.remove(&client_id);
      remove_scope = set.is_empty();
    }
    if remove_scope {
      self.bcast_by_scope.remove(&scope);
    }
  }

  fn detach_redirect(&mut self, client_id: u64) {
    let old_redir = self
      .clients
      .get_mut(&client_id)
      .and_then(|entry| entry.redirect_id.take());
    if let Some(target_id) = old_redir
      && let Some(target) = self.clients.get_mut(&target_id)
    {
      target.redirect_sources.remove(&client_id);
    }
  }

  pub(super) fn disable_tracking(&mut self, client_id: u64) {
    let was_enabled = self.clients.get(&client_id).is_some_and(|c| c.enabled);
    self.remove_client_tracked_keys(client_id);
    self.remove_client_bcast(client_id);
    self.detach_redirect(client_id);
    if let Some(entry) = self.clients.get_mut(&client_id) {
      entry.enabled = false;
      entry.bcast = false;
      entry.optin = false;
      entry.optout = false;
      entry.noloop = false;
      entry.broken_redirect = false;
      entry.caching_override = None;
      entry.prefixes.clear();
    }
    if was_enabled {
      self.dec_active();
    }
  }

  pub(super) fn apply_tracking(
    &mut self,
    client_id: u64,
    parsed: ParsedTracking,
  ) -> CoreResult<(), TrackingError> {
    let ParsedTracking::On {
      redirect_id,
      bcast,
      optin,
      optout,
      noloop,
      prefixes,
    } = parsed
    else {
      self.disable_tracking(client_id);
      return Ok(());
    };

    let (resource, scope, access_read, access_prefix, was_enabled) = {
      let entry = self
        .clients
        .get(&client_id)
        .ok_or(TrackingError::ClientClosed)?;
      (
        entry.resource,
        entry.scope,
        entry.access_read,
        entry.access_prefix.clone(),
        entry.enabled,
      )
    };
    if !access_read {
      return Err(TrackingError::Denied);
    }

    let resolved_prefixes = if bcast {
      if prefixes.len() > self.limits.max_prefixes_per_client {
        return Err(TrackingError::LimitExceeded);
      }
      if prefixes.is_empty() {
        vec![access_prefix]
      } else {
        for prefix in &prefixes {
          if !prefix.starts_with(&access_prefix) {
            return Err(TrackingError::Denied);
          }
        }
        prefixes
      }
    } else {
      Vec::new()
    };

    let target_id = match redirect_id {
      Some(raw_id) => {
        let tid = u64::try_from(raw_id).map_err(|_| TrackingError::RedirectMissing)?;
        if tid == 0 {
          return Err(TrackingError::RedirectMissing);
        }
        let target = self
          .clients
          .get(&tid)
          .ok_or(TrackingError::RedirectMissing)?;
        if target.resource != resource || !target.access_read {
          return Err(TrackingError::RedirectMissing);
        }
        Some(tid)
      }
      None => None,
    };

    // All validations succeeded; reset prior state before installing the new mode.
    self.remove_client_tracked_keys(client_id);
    self.remove_client_bcast(client_id);
    self.detach_redirect(client_id);

    if let Some(entry) = self.clients.get_mut(&client_id) {
      entry.enabled = true;
      entry.bcast = bcast;
      entry.optin = optin;
      entry.optout = optout;
      entry.noloop = noloop;
      entry.broken_redirect = false;
      entry.caching_override = None;
      entry.redirect_id = target_id;
      entry.prefixes = resolved_prefixes;
      entry.bcast_scope = bcast.then_some(scope);
    }
    if bcast {
      self
        .bcast_by_scope
        .entry(scope)
        .or_default()
        .insert(client_id);
    }
    if let Some(tid) = target_id
      && let Some(target) = self.clients.get_mut(&tid)
    {
      target.redirect_sources.insert(client_id);
    }
    if !was_enabled {
      self.inc_active();
    }
    Ok(())
  }

  pub(super) fn set_caching(
    &mut self,
    client_id: u64,
    mode: CachingMode,
  ) -> CoreResult<(), TrackingError> {
    let entry = self
      .clients
      .get_mut(&client_id)
      .ok_or(TrackingError::ClientClosed)?;
    if !entry.enabled || !(entry.optin || entry.optout) {
      return Err(TrackingError::CachingMode);
    }
    entry.caching_override = Some(matches!(mode, CachingMode::Yes));
    Ok(())
  }

  pub(super) fn consume_caching_flag(&mut self, client_id: u64) {
    if let Some(entry) = self.clients.get_mut(&client_id) {
      entry.caching_override = None;
    }
  }

  pub(super) fn begin_read_cmd(&mut self, client_id: u64) -> bool {
    self
      .clients
      .get_mut(&client_id)
      .is_some_and(ClientEntry::should_track_current)
  }

  pub(super) fn get_redir(&self, client_id: u64) -> i64 {
    self
      .clients
      .get(&client_id)
      .map_or(-1, ClientEntry::get_redir)
  }

  pub(super) fn tracking_info(&self, client_id: u64) -> TrackingInfo {
    self.clients.get(&client_id).map_or_else(
      || TrackingInfo {
        enabled: false,
        bcast: false,
        optin: false,
        optout: false,
        caching_override: None,
        noloop: false,
        broken_redirect: false,
        redirect_id: -1,
        prefixes: Vec::new(),
      },
      ClientEntry::snapshot_info,
    )
  }

  pub(super) fn update_scope(&mut self, client_id: u64, next_scope: KeyScope) {
    let old_bcast = {
      let Some(entry) = self.clients.get_mut(&client_id) else {
        return;
      };
      entry.scope = next_scope;
      if entry.bcast && entry.bcast_scope != Some(next_scope) {
        entry.bcast_scope.replace(next_scope)
      } else {
        None
      }
    };
    if let Some(prev) = old_bcast {
      let mut remove = false;
      if let Some(set) = self.bcast_by_scope.get_mut(&prev) {
        set.remove(&client_id);
        remove = set.is_empty();
      }
      if remove {
        self.bcast_by_scope.remove(&prev);
      }
      self
        .bcast_by_scope
        .entry(next_scope)
        .or_default()
        .insert(client_id);
    }
  }

  fn break_redirect_sources(
    &mut self,
    target_id: u64,
    to_wake: &mut Vec<Rc<Notify>>,
    outcome: &mut InvalidateOutcome,
  ) {
    let Some(sources) = self
      .clients
      .get_mut(&target_id)
      .map(|entry| mem::take(&mut entry.redirect_sources))
    else {
      return;
    };
    for source_id in sources {
      if source_id == target_id {
        continue;
      }
      self.remove_client_tracked_keys(source_id);
      self.remove_client_bcast(source_id);
      if let Some(source) = self.clients.get_mut(&source_id) {
        source.broken_redirect = true;
        source.caching_override = None;
      }
      outcome.merge(self.enqueue_all_to(source_id, to_wake));
    }
  }

  pub(super) fn update_access(
    &mut self,
    client_id: u64,
    access: &Access,
  ) -> (Vec<Rc<Notify>>, InvalidateOutcome) {
    let (was_enabled, was_bcast, prefix_changed, prefix_narrowed, dest_id) = {
      let Some(entry) = self.clients.get_mut(&client_id) else {
        return (Vec::new(), InvalidateOutcome::default());
      };
      let changed = entry.access_prefix != access.prefix;
      let narrowed = !entry.access_prefix.starts_with(&access.prefix);
      entry.access_read = access.read;
      entry.access_prefix.clone_from(&access.prefix);
      let dest = if entry.broken_redirect {
        None
      } else {
        Some(entry.redirect_id.unwrap_or(client_id))
      };
      (entry.enabled, entry.bcast, changed, narrowed, dest)
    };
    let mut to_wake = Vec::new();
    let mut outcome = InvalidateOutcome::default();
    if !access.read || prefix_narrowed {
      self.break_redirect_sources(client_id, &mut to_wake, &mut outcome);
    }
    if !was_enabled {
      return (to_wake, outcome);
    }
    if !access.read {
      self.disable_tracking(client_id);
      outcome.merge(self.enqueue_all_to(client_id, &mut to_wake));
      return (to_wake, outcome);
    }
    if prefix_changed {
      self.remove_client_tracked_keys(client_id);
      let bcast_emptied = if was_bcast {
        if let Some(entry) = self.clients.get_mut(&client_id) {
          entry
            .prefixes
            .retain(|prefix| prefix.starts_with(&access.prefix));
          entry.prefixes.is_empty()
        } else {
          false
        }
      } else {
        false
      };
      if bcast_emptied {
        self.disable_tracking(client_id);
        let notify_id = dest_id.unwrap_or(client_id);
        outcome.merge(self.enqueue_all_to(notify_id, &mut to_wake));
      } else if let Some(tid) = dest_id {
        outcome.merge(self.enqueue_all_to(tid, &mut to_wake));
      }
      return (to_wake, outcome);
    }
    (to_wake, outcome)
  }

  pub(super) fn unregister(&mut self, client_id: u64) -> Vec<Rc<Notify>> {
    let mut to_wake = Vec::new();
    let Some(resource) = self.clients.get(&client_id).map(|entry| entry.resource) else {
      return to_wake;
    };

    self.disable_tracking(client_id);
    let mut outcome = InvalidateOutcome::default();
    self.break_redirect_sources(client_id, &mut to_wake, &mut outcome);

    self.clients.remove(&client_id);
    let mut remove_res = false;
    if let Some(res_table) = self.resources.get_mut(&resource) {
      res_table.clients.remove(&client_id);
      remove_res = res_table.is_empty();
    }
    if remove_res {
      self.resources.remove(&resource);
    }
    to_wake
  }

  pub(super) fn stats(&self) -> TrackingStats {
    TrackingStats {
      clients: self.clients.len(),
      active_tracking: self.active_trackers.get(),
      resources: self.resources.len(),
      scopes: self.scopes.len(),
      tracked_keys: self.total_tracked_keys,
      bcast_scopes: self.bcast_by_scope.len(),
      bcast_clients: self.bcast_by_scope.values().map(HashSet::len).sum(),
    }
  }
}
