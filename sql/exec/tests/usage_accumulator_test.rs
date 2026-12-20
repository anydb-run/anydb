//! Regression tests ensuring `UsageAccumulator` stays inline with no map.

use core::mem::size_of;

use anydb_base::{DatabaseId, OrgId};
use anydb_exec::UsageAccumulator;
use anydb_kv::RpcUsage;

#[test]
fn usage_accumulator_keeps_inline_scalar_slot_without_hashmap() {
  // Inline fields only: Option<(OrgId, DatabaseId)> + 2 * UsageDelta + u16.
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

  acc.record_sql_cpu_ns(1_400);
  let d1 = acc.commit(org1, db1);
  assert_eq!(d1.sql_cpu_us, 1);
  assert_eq!(acc.bucket_cnt(), 1);
  assert_eq!(acc.bucket(org1, db1).sql_cpu_us, 1);

  // Sub-microsecond remainder carries over into the next statement.
  acc.record_sql_cpu_ns(700);
  acc.record_rpc(
    RpcUsage {
      tikv_cpu_ns: 5_000,
      processed_key_cnt: 3,
      processed_byte_cnt: 128,
      write_byte_cnt: 64,
    },
    Some("external"),
  );
  let d2 = acc.commit(org1, db1);
  assert_eq!(d2.sql_cpu_us, 1);
  assert_eq!(d2.tikv_cpu_us, 5);
  assert_eq!(d2.processed_key_cnt, 3);
  assert_eq!(d2.processed_byte_cnt, 128);
  assert_eq!(d2.write_byte_cnt, 64);
  assert_eq!(acc.bucket_cnt(), 1);
  assert_eq!(acc.bucket(org1, db1).sql_cpu_us, 2);

  // Switching identity reuses the single inline slot instead of growing a map.
  acc.record_sql_cpu(9);
  let d3 = acc.commit(org2, db2);
  assert_eq!(d3.sql_cpu_us, 9);
  assert_eq!(acc.bucket_cnt(), 1);
  assert_eq!(acc.bucket(org2, db2).sql_cpu_us, 9);
  assert_eq!(acc.bucket(org1, db1).sql_cpu_us, 0);
}
