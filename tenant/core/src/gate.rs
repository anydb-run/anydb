//! Per-core `Rc` gate slots with single-write ancestor propagation.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_tenant::TenantGate;

/// One cached tenant policy gate node linked to its parent slot.
pub struct GateSlot {
  local: Cell<TenantGate>,
  valid: Cell<bool>,
  parent: Option<Rc<GateSlot>>,
}

impl GateSlot {
  /// Creates a slot with its immediate parent slot.
  pub fn new(local: TenantGate, parent: Option<Rc<GateSlot>>) -> Self {
    Self {
      local: Cell::new(local),
      valid: Cell::new(true),
      parent,
    }
  }

  /// Replaces the local gate with one `Cell::set`, propagating to all descendants.
  pub fn set_local(&self, gate: TenantGate) {
    self.local.set(gate);
    self.valid.set(true);
  }

  /// Replaces the local gate only when the incoming epoch is not older.
  pub fn set_local_monotonic(&self, gate: TenantGate) {
    if gate.epoch >= self.local.get().epoch {
      self.set_local(gate);
    }
  }

  /// Returns the currently stored local gate.
  pub fn local_gate(&self) -> TenantGate {
    self.local.get()
  }

  /// Marks this cached slot invalid (used on eviction or retirement) so descendants fail closed.
  pub fn invalidate(&self) {
    self.valid.set(false);
  }

  /// Returns `true` when this node and every ancestor node in the chain remain valid.
  pub fn is_valid(&self) -> bool {
    if !self.valid.get() {
      return false;
    }
    let mut parent = self.parent.as_deref();
    while let Some(slot) = parent {
      if !slot.valid.get() {
        return false;
      }
      parent = slot.parent.as_deref();
    }
    true
  }

  /// Composes this node gate with every ancestor gate along the cached parent chain.
  /// Returns `None` if this slot or any ancestor has been invalidated.
  pub fn effective(&self) -> Option<TenantGate> {
    if !self.valid.get() {
      return None;
    }
    let mut gate = self.local.get();
    let local_mask = gate.has_local_rule_mask;
    let mut parent = self.parent.as_deref();
    while let Some(slot) = parent {
      if !slot.valid.get() {
        return None;
      }
      gate = gate.meet(slot.local.get());
      parent = slot.parent.as_deref();
    }
    gate.has_local_rule_mask = local_mask;
    Some(gate)
  }
}
