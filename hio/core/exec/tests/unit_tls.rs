//! Bare core-local slots and the hook dispatch of the scheduler TLS.

#![cfg(feature = "std")]

use hio_exec::{
  __test_tls::{
    check_with_state, resolve, slot_clear_cur_and_owner, slot_next_ctx_id, slot_owner_id,
  },
  BareCoreTlsSlot,
};

#[test]
fn bare_slot_keeps_state_across_access() {
  let slot = Box::new(BareCoreTlsSlot::new());
  let id = slot_next_ctx_id(&slot);
  assert_eq!(id, 1);
  slot_clear_cur_and_owner(&slot);
  assert_eq!(slot_next_ctx_id(&slot), 2);
  let owner = slot_owner_id(&slot);
  assert_eq!(owner, slot_owner_id(&slot));
  assert_ne!(owner, 0);
}

#[test]
fn bare_slot_is_independent() {
  let a = Box::new(BareCoreTlsSlot::new());
  let b = Box::new(BareCoreTlsSlot::new());
  assert_eq!(slot_next_ctx_id(&a), 1);
  assert_eq!(slot_next_ctx_id(&a), 2);
  assert_eq!(slot_next_ctx_id(&b), 1);
}

#[test]
fn bare_hook_selects_the_registered_core_slot() {
  static SLOT_LOW: BareCoreTlsSlot = BareCoreTlsSlot::new();
  static SLOT_HIGH: BareCoreTlsSlot = BareCoreTlsSlot::new();

  fn cur_core_id() -> usize {
    1
  }

  fn slot_of(core_id: usize) -> *mut BareCoreTlsSlot {
    let slot = if core_id == 1 {
      &raw const SLOT_LOW
    } else {
      &raw const SLOT_HIGH
    };
    slot.cast_mut()
  }

  let other = (&raw const SLOT_HIGH).cast_mut();
  let selected = resolve(Some((cur_core_id, slot_of)), other);
  assert_eq!(selected, (&raw const SLOT_LOW).cast_mut());

  let fallback = (&raw const SLOT_HIGH).cast_mut();
  let chosen = resolve(None, fallback);
  assert_eq!(chosen, fallback);
}

#[test]
fn with_state_is_stable_on_one_thread() {
  check_with_state();
}
