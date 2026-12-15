//! Internal-accounting flag of one fixed-size usage slice.

use core::mem::size_of;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UsageSlice};

#[test]
fn internal_flag_round_trips_without_changing_the_width() {
  let slice = UsageSlice::new(
    EngineKind::Pg,
    1,
    OrgId::new(2),
    DatabaseId::new(3),
    RoleId::new(4),
  );
  assert!(!slice.is_internal());
  let internal = slice.with_internal(true);
  assert!(internal.is_internal());
  assert_eq!(internal, slice.with_internal(false).with_internal(true));
  assert!(!internal.with_internal(false).is_internal());
  assert_eq!(size_of::<UsageSlice>(), 112);
}
