//! Generation wrap of a slot returning to the free list.

use hio_slab::{CompleteAction, IN_FLIGHT_GEN_MAX, InFlightSlot, SlotState};

#[test]
fn reset_free_wraps_after_gen_max() {
  // The last usable generation still advances and returns to the free list.
  let mut slot = InFlightSlot::new(IN_FLIGHT_GEN_MAX - 1);
  slot.arm(0, 0);
  let _ = slot.reset_free();
  assert_eq!(slot.r#gen(), IN_FLIGHT_GEN_MAX);
  assert_eq!(slot.state(), SlotState::Free);

  // A release at the cap wraps to generation one, so the slot never retires.
  let mut slot = InFlightSlot::new(IN_FLIGHT_GEN_MAX);
  slot.arm(1, 2);
  assert!(matches!(slot.complete(7, 3, false), CompleteAction::None));
  assert_eq!(slot.state(), SlotState::Completed);
  assert_eq!(slot.take_result(), Some((7, 3)));

  let _ = slot.reset_free();
  assert_eq!(slot.r#gen(), 1);
  assert_eq!(slot.state(), SlotState::Free);
  assert!(!slot.has_orphan_ctx());
  assert_eq!(slot.take_result(), None);

  // The wrapped slot is reusable again.
  slot.arm(1, 2);
  slot.complete(8, 4, false);
  let _ = slot.reset_free();
  assert_eq!(slot.r#gen(), 2);
  assert_eq!(slot.state(), SlotState::Free);
}
