//! Per-acquisition bookkeeping: fresh-slice tracking and scope pinning.

use core::{array::from_fn, cell::RefCell};
use std::time::Instant;

use ihash::HashMap;

use super::idle::drop_idle_slot;
use crate::{key::ConnLeaseScope, model::ConnLeaseSlice, quota::ConnPlan};

/// Per-scope quota state kept in the one lazily grown connection map.
#[derive(Debug, Default)]
pub(super) struct ConnSlot {
  /// Connections currently using this scope.
  pub(super) used: u32,
  /// Whether `used` accounts connections whose plan counted this finite layer.
  pub(super) counted: bool,
  /// Resident durable slice, if one was granted.
  pub(super) slice: Option<ConnLeaseSlice>,
  /// Whether a release of `slice` is in flight.
  pub(super) releasing: bool,
  /// Layer cap recorded for a database scope known only at login time.
  pub(super) cap: u32,
  /// Acquisitions currently pinning the scope.
  pub(super) pin: u32,
  /// Time the last connection of this scope disconnected.
  pub(super) release_at: Option<Instant>,
}

/// Fresh slices reserved by one in-flight connection acquisition.
///
/// One plan has at most four finite layers, so the tracker fits in a fixed
/// array and records only slices this attempt obtained from the store. A slice
/// renewed in place is left out: it may already serve other connections.
#[derive(Debug, Default)]
pub(super) struct FreshSlice {
  slot: [Option<(ConnLeaseScope, ConnLeaseSlice)>; 4],
}

impl FreshSlice {
  /// Records one freshly reserved slice.
  pub(super) fn record(&mut self, scope: ConnLeaseScope, slice: ConnLeaseSlice) {
    if let Some(entry) = self.slot.iter_mut().find(|entry| entry.is_none()) {
      *entry = Some((scope, slice));
    }
  }

  /// Fresh slices recorded so far.
  pub(super) fn iter(&self) -> impl Iterator<Item = (ConnLeaseScope, ConnLeaseSlice)> + '_ {
    self.slot.iter().filter_map(|entry| *entry)
  }
}

/// Synchronously pins every scope of an in-flight connection acquisition so a
/// concurrent release cannot delete an earlier layer's slice before every layer
/// finishes reserving and increments `conn_used`.
///
/// Only finite layers are pinned: an unlimited layer owns no counter and no
/// slice, so touching it would create exactly the resident row this guard is
/// meant to avoid.
pub(super) struct ScopePinGuard<'a> {
  conn: &'a RefCell<HashMap<ConnLeaseScope, ConnSlot>>,
  active_slot: [Option<ConnLeaseScope>; 4],
}

impl<'a> ScopePinGuard<'a> {
  /// Increments the active acquisition count of every finite layer of `plan`.
  pub(super) fn acquire(
    conn: &'a RefCell<HashMap<ConnLeaseScope, ConnSlot>>,
    plan: &ConnPlan,
  ) -> Self {
    let active_slot: [Option<ConnLeaseScope>; 4] = from_fn(|idx| {
      plan.cap_slot.get(idx).copied().flatten()?;
      plan.scope_slot.get(idx).copied()
    });
    {
      let mut map = conn.borrow_mut();
      for scope in active_slot.into_iter().flatten() {
        let slot = map.entry(scope).or_default();
        slot.pin = slot.pin.saturating_add(1);
      }
    }
    Self { conn, active_slot }
  }
}

impl Drop for ScopePinGuard<'_> {
  fn drop(&mut self) {
    let mut map = self.conn.borrow_mut();
    for scope in self.active_slot.into_iter().flatten() {
      if let Some(slot) = map.get_mut(&scope) {
        slot.pin = slot.pin.saturating_sub(1);
      }
      // A rejected acquisition may have pinned a layer and then failed before
      // counting it, so the pin-only row must not stay resident.
      drop_idle_slot(&mut map, scope);
    }
  }
}
