//! Per-core PostgreSQL advisory lock coordination.
//!
//! Advisory locks are owned by one backend session and never touch tuple data.
//! The state lives on the engine core (`!Send`, `RefCell`), so acquisition and
//! release are plain map operations with no cross-thread synchronization.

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
}

impl AdvisoryLockState {
  /// Creates an empty lock table.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Acquires `key` for `session`.
  ///
  /// A free key is granted immediately. A key held by another session yields
  /// `Ok(false)` for the `try` variants and a `55P03` error for the blocking
  /// variants, which PostgreSQL clients treat as lock contention.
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

  /// Releases one acquisition of `key` held by `session`.
  ///
  /// Session-level acquisitions are released before transaction-level ones.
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
    }
    true
  }

  /// Releases every session-level and transaction-level lock of `session`.
  ///
  /// Called when a backend disconnects.
  pub fn release_all(&mut self, session: u64) {
    self.holder_map.retain(|_, holder_li| {
      holder_li.retain(|holder| holder.session != session);
      !holder_li.is_empty()
    });
  }

  /// Releases only the transaction-scoped locks of `session`.
  pub fn release_xact(&mut self, session: u64) {
    self.holder_map.retain(|_, holder_li| {
      holder_li.retain(|holder| !(holder.session == session && holder.xact));
      !holder_li.is_empty()
    });
  }

  /// Whether `session` currently holds `key`.
  pub fn held_by(&self, session: u64, key: AdvisoryKey) -> bool {
    self
      .holder_map
      .get(&key)
      .is_some_and(|holder_li| holder_li.iter().any(|holder| holder.session == session))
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
