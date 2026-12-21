//! Raw usage delta layout and saturating accumulation.

use core::{cell::Cell, mem::size_of};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, record_meta_usage_delta, set_meta_usage_sink,
};

#[test]
fn raw_usage_delta_is_a_plain_scalar_record() {
  let mut total = RawUsageDelta::new(3, 4, -128);
  assert!(!total.is_zero());
  assert_eq!(size_of::<RawUsageDelta>(), 40);
  total.add(RawUsageDelta::new(2, 1, 256).with_io_byte(700, 900));
  assert_eq!(total.read_row_cnt, 5);
  assert_eq!(total.write_row_cnt, 5);
  assert_eq!(total.storage_byte_delta, 128);
  assert_eq!(total.read_byte, 700);
  assert_eq!(total.write_byte, 900);
  total.add(RawUsageDelta::new(0, 0, -128));
  assert_eq!(total.storage_byte_delta, 0);
  assert!(!total.is_zero());
  assert!(RawUsageDelta::default().is_zero());
}

#[test]
fn meta_usage_delta_accumulates_saturating() {
  assert_eq!(size_of::<MetaUsageDelta>(), 32);
  let mut total = MetaUsageDelta::new(128, 1, 2, 3);
  total.add(MetaUsageDelta::new(-28, 0, -2, 4));
  assert_eq!(total, MetaUsageDelta::new(100, 1, 0, 7));
  assert!(!total.is_zero());
  assert!(MetaUsageDelta::default().is_zero());
  let mut max = MetaUsageDelta::new(i64::MAX, 0, 0, 0);
  max.add(MetaUsageDelta::new(1, 0, 0, 0));
  assert_eq!(max.meta_byte_delta, i64::MAX);
}

#[test]
fn meta_usage_callback_is_per_thread_and_skips_zero() {
  let count = Rc::new(Cell::new(0_u32));
  let last = Rc::new(Cell::new((0_u64, 0_u64, 0_i64)));
  let sink_count = Rc::clone(&count);
  let sink_last = Rc::clone(&last);
  set_meta_usage_sink(Some(Rc::new(move |org_id, db_id, delta| {
    sink_count.set(sink_count.get().saturating_add(1));
    sink_last.set((org_id.get(), db_id.get(), delta.meta_byte_delta));
  })));
  record_meta_usage_delta(OrgId::new(7), DatabaseId::new(9), MetaUsageDelta::default());
  assert_eq!(count.get(), 0);
  record_meta_usage_delta(
    OrgId::new(7),
    DatabaseId::new(9),
    MetaUsageDelta::new(64, 0, 1, 0),
  );
  assert_eq!(count.get(), 1);
  assert_eq!(last.get(), (7, 9, 64));
  set_meta_usage_sink(None);
  record_meta_usage_delta(
    OrgId::new(7),
    DatabaseId::new(9),
    MetaUsageDelta::new(1, 0, 0, 0),
  );
  assert_eq!(count.get(), 1);
}
