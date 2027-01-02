//! Session, LISTEN/NOTIFY and pending delivery state.

use anydb_spi_kv::KvStore;

use super::*;

/// Hard cap on distinct `LISTEN` subscriptions per session (`GV8_10`).
const MAX_LISTEN_PER_SESSION: usize = 1024;
/// Hard cap on queued unconsumed notifications per session.
const MAX_PENDING_PER_SESSION: usize = 4096;
/// Hard cap on total queued notification bytes per session.
const MAX_PENDING_BYTES_PER_SESSION: usize = 4 * 1024 * 1024;

/// Notification state of one session.
pub(crate) struct SessionTier2 {
  /// Channels this session listens on in registration order, scoped by `(org, database)`.
  pub(crate) listen: ListenSet,
  /// Exact membership set for O(1) duplicate checks on `LISTEN` (`GV8_10`).
  pub(crate) listen_set: HashSet<ListenKey>,
  /// Notifications delivered but not yet consumed: `(pid, channel, payload)`.
  pub(crate) pending: Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Total byte footprint currently buffered inside `pending`.
  pub(crate) pending_bytes: usize,
  /// Whether `pending` hit the hard queue budget and dropped overflow entries.
  pub(crate) pending_overflow: bool,
  /// Event-driven wake handle observed by the session's notification waiter.
  pub(crate) wake: Rc<Notify>,
}

impl Default for SessionTier2 {
  fn default() -> Self {
    Self {
      listen: Vec::new(),
      listen_set: HashSet::default(),
      pending: Vec::new(),
      pending_bytes: 0,
      pending_overflow: false,
      wake: Rc::new(Notify::new()),
    }
  }
}

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Creates empty Tier-2 state over one static backend.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates a session identifier.
  pub fn new_session(&self) -> u64 {
    let id = self.next_session.get();
    self.next_session.set(id.saturating_add(1));
    self
      .session_map
      .borrow_mut()
      .insert(id, SessionTier2::default());
    id
  }

  /// Releases every Tier-2 resource of one session.
  ///
  /// Removing the entry drops its listener set and queued notifications, so a
  /// session that ends its connection leaves no fan-out state behind.
  pub fn drop_session(&self, session: u64) {
    if let Some(removed) = self.session_map.borrow_mut().remove(&session) {
      let mut index = self.listen_index.borrow_mut();
      for (org, db, chan) in removed.listen {
        let idx_key = (org, db, LocalHipStr::from(chan.as_ref()));
        if let Some(set) = index.get_mut(&idx_key) {
          set.remove(&session);
          if set.is_empty() {
            index.remove(&idx_key);
          }
        }
      }
    }
    // Trigger recursion guards live in a thread-local map keyed by session id,
    // so they must be released together with the Tier-2 session entry.
    super::trigger::forget_session(session);
  }

  /// Evicts every Tier-2 entry owned by one `(org, database)` pair.
  ///
  /// `DROP DATABASE` removes the stored rows first; this clears the compiled
  /// routine and partition caches so a recreated database with the same name
  /// never observes stale in-memory definitions.
  pub fn drop_db_state(&self, org_id: OrgId, db_id: DatabaseId) {
    self.func_map.borrow_mut().evict_db(org_id, db_id);
    self
      .part_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == org_id && *db == db_id));
    self
      .listen_index
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == org_id && *db == db_id));
    for state in self.session_map.borrow_mut().values_mut() {
      state
        .listen
        .retain(|(tid, db, _)| !(*tid == org_id && *db == db_id));
      state
        .listen_set
        .retain(|(tid, db, _)| !(*tid == org_id && *db == db_id));
    }
  }

  /// Number of live sessions with Tier-2 state.
  #[inline]
  pub fn session_cnt(&self) -> usize {
    self.session_map.borrow().len()
  }

  /// Subscribes one session to `channel`.
  ///
  /// # Errors
  ///
  /// Rejects an empty or overlong channel name.
  pub fn listen(
    &self,
    session: u64,
    org: OrgId,
    db: DatabaseId,
    channel: &str,
  ) -> Result<(), String> {
    Notification::validate_channel(channel).map_err(|err| err.to_string())?;
    let mut map = self.session_map.borrow_mut();
    let state = map.entry(session).or_default();
    let key: ListenKey = (org, db, channel.into());
    if !state.listen_set.contains(&key) {
      if state.listen_set.len() >= MAX_LISTEN_PER_SESSION {
        return Err(format!(
          "session exceeded maximum active LISTEN channel limit ({MAX_LISTEN_PER_SESSION})"
        ));
      }
      state.listen_set.insert(key.clone());
      state.listen.push(key);
      let idx_key = (org, db, LocalHipStr::from(channel));
      self
        .listen_index
        .borrow_mut()
        .entry(idx_key)
        .or_default()
        .insert(session);
    }
    Ok(())
  }

  /// Removes one subscription, or every subscription for `None`.
  ///
  /// # Errors
  ///
  /// Rejects an invalid channel name.
  pub fn unlisten(
    &self,
    session: u64,
    org: OrgId,
    db: DatabaseId,
    channel: Option<&str>,
  ) -> Result<(), String> {
    let mut map = self.session_map.borrow_mut();
    let state = map.entry(session).or_default();
    let mut index = self.listen_index.borrow_mut();
    match channel {
      Some(channel) => {
        Notification::validate_channel(channel).map_err(|err| err.to_string())?;
        let key: ListenKey = (org, db, channel.into());
        if state.listen_set.remove(&key) {
          state.listen.retain(|k| k != &key);
          let idx_key = (org, db, LocalHipStr::from(channel));
          if let Some(set) = index.get_mut(&idx_key) {
            set.remove(&session);
            if set.is_empty() {
              index.remove(&idx_key);
            }
          }
        }
      }
      None => {
        state.listen.retain(|(listen_org, listen_db, chan)| {
          let drop = *listen_org == org && *listen_db == db;
          if drop {
            let idx_key = (org, db, LocalHipStr::from(chan.as_ref()));
            if let Some(set) = index.get_mut(&idx_key) {
              set.remove(&session);
              if set.is_empty() {
                index.remove(&idx_key);
              }
            }
          }
          !drop
        });
        state
          .listen_set
          .retain(|(listen_org, listen_db, _)| *listen_org != org || *listen_db != db);
      }
    }
    Ok(())
  }

  /// Fans committed notifications of `(org, db)` out to matching listeners via reverse index (`GV8_10`).
  pub fn deliver_from(
    &self,
    pid: u32,
    org: OrgId,
    db: DatabaseId,
    notification_li: &[Notification],
  ) {
    if notification_li.is_empty() {
      return;
    }
    let index = self.listen_index.borrow();
    let mut map = self.session_map.borrow_mut();
    for notification in notification_li {
      let idx_key = (org, db, LocalHipStr::from(notification.channel()));
      let Some(subscriber_li) = index.get(&idx_key) else {
        continue;
      };
      let msg_bytes = notification.channel().len() + notification.payload().len();
      for &sid in subscriber_li {
        let Some(state) = map.get_mut(&sid) else {
          continue;
        };
        if state.pending_overflow
          || state.pending.len() >= MAX_PENDING_PER_SESSION
          || state.pending_bytes.saturating_add(msg_bytes) > MAX_PENDING_BYTES_PER_SESSION
        {
          state.pending_overflow = true;
        } else {
          state.pending_bytes = state.pending_bytes.saturating_add(msg_bytes);
          state.pending.push((
            pid,
            LocalHipStr::from(notification.channel().to_owned()),
            LocalHipStr::from(notification.payload().to_owned()),
          ));
        }
        state.wake.notify_one();
      }
    }
  }

  /// Active `LISTEN` channels of one session in `(org, db)`, in registration order.
  ///
  /// The session view exposes the list through `pg_listening_channels()`, so a
  /// statement cannot observe another session's or database's subscriptions.
  pub fn listening_channel_li(&self, session: u64, org: OrgId, db: DatabaseId) -> Vec<String> {
    self
      .session_map
      .borrow()
      .get(&session)
      .map(|state| {
        state
          .listen
          .iter()
          .filter(|(listen_org, listen_db, _)| *listen_org == org && *listen_db == db)
          .map(|(_, _, channel)| channel.as_ref().to_owned())
          .collect()
      })
      .unwrap_or_default()
  }

  /// Whether one session listens on at least one channel.
  pub fn is_listening(&self, session: u64) -> bool {
    self
      .session_map
      .borrow()
      .get(&session)
      .is_some_and(|state| !state.listen.is_empty())
  }

  /// Returns the event-driven wake handle of one session.
  pub fn wake_handle(&self, session: u64) -> Rc<Notify> {
    self
      .session_map
      .borrow()
      .get(&session)
      .map_or_else(|| Rc::new(Notify::new()), |state| Rc::clone(&state.wake))
  }

  /// Drains the notifications queued for one session, resetting its byte budget.
  pub fn take_pending(
    &self,
    session: u64,
  ) -> Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)> {
    let mut map = self.session_map.borrow_mut();
    map
      .get_mut(&session)
      .map(|state| {
        state.pending_bytes = 0;
        take(&mut state.pending)
      })
      .unwrap_or_default()
  }

  /// Returns and clears whether `session` overflowed its pending notification queue budget.
  pub fn take_pending_overflow(&self, session: u64) -> bool {
    let mut map = self.session_map.borrow_mut();
    map
      .get_mut(&session)
      .is_some_and(|state| take(&mut state.pending_overflow))
  }
}
