//! Per-core `Rc` gate slots with single-write ancestor propagation.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_tenant::TenantGate;

/// One cached tenant policy gate node linked to its parent slot.
pub struct GateSlot {
  local: Cell<TenantGate>,
  parent: Option<Rc<GateSlot>>,
}

impl GateSlot {
  /// Creates a slot with its immediate parent slot.
  pub fn new(local: TenantGate, parent: Option<Rc<GateSlot>>) -> Self {
    Self {
      local: Cell::new(local),
      parent,
    }
  }

  /// Returns the local gate stored on this node.
  pub fn local(&self) -> TenantGate {
    self.local.get()
  }

  /// Replaces the local gate with one `Cell::set`, propagating to all descendants.
  pub fn set_local(&self, gate: TenantGate) {
    self.local.set(gate);
  }

  /// Composes this node gate with every ancestor gate along the cached parent chain.
  pub fn effective(&self) -> TenantGate {
    let mut gate = self.local.get();
    let local_mask = gate.has_local_rule_mask;
    let mut parent = self.parent.as_deref();
    while let Some(slot) = parent {
      gate = gate.meet(slot.local.get());
      parent = slot.parent.as_deref();
    }
    gate.has_local_rule_mask = local_mask;
    gate
  }
}
