//! Regression tests ensuring `UsageAccumulator` stays inline with no map.

use core::mem::size_of;

use anydb_base::{DatabaseId, OrgId};
use anydb_exec::{UsageAccumulator, UsageDelta};

#[test]
fn usage_accumulator_keeps_inline_scalar_slot_without_hashmap() {
  // Inline fields only: Option<(OrgId, DatabaseId)> + 2 * UsageDelta.
  assert!(
    size_of::<UsageAccumulator>() <= 128,
    "unexpected UsageAccumulator size: {}",
    size_of::<UsageAccumulator>()
  );

  let mut acc = UsageAccumulator::new();
  assert_eq!(acc.bucket_cnt(), 0);

  let org1 = OrgId::new(1);
  let db1 = DatabaseId::new(10);
  let org2 = OrgId::new(2);
  let db2 = DatabaseId::new(20);

  acc.record_usage(
    UsageDelta {
      read_row_cnt: 7,
      processed_key_cnt: 3,
      processed_byte_cnt: 128,
      write_byte_cnt: 64,
    },
    Some("external"),
  );
  let d1 = acc.commit(org1, db1);
  assert_eq!(d1.read_row_cnt, 7);
  assert_eq!(d1.processed_key_cnt, 3);
  assert_eq!(d1.processed_byte_cnt, 128);
  assert_eq!(d1.write_byte_cnt, 64);
  assert_eq!(acc.bucket_cnt(), 1);
  assert_eq!(acc.bucket(org1, db1).processed_key_cnt, 3);

  // Internal traffic never enters the billable accumulator.
  acc.record_usage(
    UsageDelta {
      read_row_cnt: 50,
      processed_key_cnt: 100,
      processed_byte_cnt: 100,
      write_byte_cnt: 1,
    },
    Some("internal_gc"),
  );
  let internal = acc.commit(org1, db1);
  assert!(internal.is_zero());
  assert_eq!(acc.bucket(org1, db1).read_row_cnt, 7);
  assert_eq!(acc.bucket(org1, db1).processed_key_cnt, 3);

  // Switching identity reuses the single inline slot instead of growing a map.
  acc.record_usage(
    UsageDelta {
      read_row_cnt: 4,
      processed_key_cnt: 9,
      processed_byte_cnt: 0,
      write_byte_cnt: 0,
    },
    Some("external"),
  );
  let d2 = acc.commit(org2, db2);
  assert_eq!(d2.read_row_cnt, 4);
  assert_eq!(d2.processed_key_cnt, 9);
  assert_eq!(acc.bucket_cnt(), 1);
  assert_eq!(acc.bucket(org2, db2).processed_key_cnt, 9);
  assert_eq!(acc.bucket(org1, db1).processed_key_cnt, 0);
}
