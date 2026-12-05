//! Per-core PostgreSQL advisory lock coordination.
//!
//! Advisory locks are owned by one backend session and never touch tuple data.
//! The state lives on the engine core (`!Send`, `RefCell`), so acquisition and
//! release are plain map operations with no cross-thread synchronization.

use std::rc::Rc;

use hio::sync::Notify;
use ihash::HashMap;

use crate::error::{Error, Result};

/// PostgreSQL advisory lock key, either one `bigint` or two `int4` halves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdvisoryKey {
  /// Single 64-bit key.
  Big(i64),
  /// Pair of 32-bit keys.
  Pair(i32, i32),
}

/// One session holding a key, with its acquisition count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AdvisoryHolder {
  session: u64,
  xact: bool,
  count: u32,
}

/// Advisory lock table shared by every session of one engine core.
#[derive(Debug, Default)]
pub struct AdvisoryLockState {
  holder_map: HashMap<AdvisoryKey, Vec<AdvisoryHolder>>,
  waiter_map: HashMap<AdvisoryKey, Rc<Notify>>,
}

impl AdvisoryLockState {
  /// Creates an empty lock table.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns or allocates the per-key waiter notifier.
  pub fn notify_for(&mut self, key: AdvisoryKey) -> Rc<Notify> {
    Rc::clone(
      self
        .waiter_map
        .entry(key)
        .or_insert_with(|| Rc::new(Notify::new())),
    )
  }

  /// Wakes every waiter queued for `key` and removes the stale entry.
  fn wake_key(&mut self, key: AdvisoryKey) {
    if let Some(notify) = self.waiter_map.remove(&key) {
      notify.notify_waiter_li();
    }
  }

  /// Acquires `key` for `session`.
  ///
  /// A free key is granted immediately. A key held by another session yields
  /// `Ok(false)` for the `try` variants and [`Error::LockNotAvailable`] for
  /// blocking variants so the async executor can yield on [`Self::notify_for`].
  pub fn acquire(
    &mut self,
    session: u64,
    key: AdvisoryKey,
    xact: bool,
    blocking: bool,
  ) -> Result<bool> {
    let holder_li = self.holder_map.entry(key).or_default();
    if let Some(holder) = holder_li
      .iter_mut()
      .find(|holder| holder.session == session && holder.xact == xact)
    {
      holder.count = holder.count.saturating_add(1);
      return Ok(true);
    }
    if let Some(holder) = holder_li.iter().find(|holder| holder.session != session) {
      return if blocking {
        Err(Error::LockNotAvailable(format!(
          "advisory lock held by session {}",
          holder.session
        )))
      } else {
        Ok(false)
      };
    }
    holder_li.push(AdvisoryHolder {
      session,
      xact,
      count: 1,
    });
    Ok(true)
  }

  /// Releases one session-level acquisition of `key` held by `session`.
  ///
  /// Transaction-level acquisitions are not affected and are released only at
  /// transaction end.
  pub fn release(&mut self, session: u64, key: AdvisoryKey) -> bool {
    let Some(holder_li) = self.holder_map.get_mut(&key) else {
      return false;
    };
    let Some(index) = holder_li
      .iter()
      .position(|holder| holder.session == session && !holder.xact)
    else {
      return false;
    };
    if let Some(holder) = holder_li.get_mut(index) {
      holder.count = holder.count.saturating_sub(1);
      if holder.count == 0 {
        holder_li.remove(index);
      }
    }
    if holder_li.is_empty() {
      self.holder_map.remove(&key);
      self.wake_key(key);
    }
    true
  }

  /// Releases only the session-level locks of `session`, keeping transaction locks intact.
  pub fn release_session(&mut self, session: u64) {
    self.release_matching(|holder| holder.session == session && !holder.xact);
  }

  /// Releases every session-level and transaction-level lock of `session`.
  ///
  /// Called when a backend disconnects.
  pub fn release_all(&mut self, session: u64) {
    self.release_matching(|holder| holder.session == session);
  }

  /// Releases only the transaction-scoped locks of `session`.
  pub fn release_xact(&mut self, session: u64) {
    self.release_matching(|holder| holder.session == session && holder.xact);
  }

  fn release_matching(&mut self, mut drop_holder: impl FnMut(&AdvisoryHolder) -> bool) {
    let mut released_key_li = Vec::new();
    self.holder_map.retain(|&key, holder_li| {
      let before = holder_li.len();
      holder_li.retain(|holder| !drop_holder(holder));
      let empty = holder_li.is_empty();
      if empty && before > 0 {
        released_key_li.push(key);
      }
      !empty
    });
    for key in released_key_li {
      self.wake_key(key);
    }
  }

  /// Whether `session` currently holds `key`.
  pub fn held_by(&self, session: u64, key: AdvisoryKey) -> bool {
    self
      .holder_map
      .get(&key)
      .is_some_and(|holder_li| holder_li.iter().any(|holder| holder.session == session))
  }

  /// Whether `session` holds at least one advisory lock.
  ///
  /// An idle session that still holds a lock must not be dehydrated, because
  /// dropping it would silently release the lock.
  pub fn session_holds(&self, session: u64) -> bool {
    self
      .holder_map
      .values()
      .any(|holder_li| holder_li.iter().any(|holder| holder.session == session))
  }

  /// Total number of live holders across every key.
  pub fn holder_cnt(&self) -> usize {
    self
      .holder_map
      .values()
      .map(|holder_li| holder_li.len())
      .sum()
  }
}
