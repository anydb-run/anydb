//! Raw usage delta layout and saturating accumulation.

use core::mem::size_of;

use anydb_base::RawUsageDelta;

#[test]
fn raw_usage_delta_is_a_three_scalar_triple() {
  let mut total = RawUsageDelta::new(3, 4, -128);
  assert!(!total.is_zero());
  assert_eq!(size_of::<RawUsageDelta>(), 24);
  total.add(RawUsageDelta::new(2, 1, 256));
  assert_eq!(total.read_row_cnt, 5);
  assert_eq!(total.write_row_cnt, 5);
  assert_eq!(total.storage_byte_delta, 128);
  total.add(RawUsageDelta::new(0, 0, -128));
  assert_eq!(total.storage_byte_delta, 0);
  assert!(!total.is_zero());
  assert!(RawUsageDelta::default().is_zero());
}
