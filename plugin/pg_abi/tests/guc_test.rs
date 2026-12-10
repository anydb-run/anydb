//! GUC store borrow discipline when a host-side allocation fails.

use anydb_pg_abi::test_support as ts;

#[test]
fn failed_string_allocation_releases_the_store_borrow() {
  ts::guc_seed_string("demo.flag", "");
  assert!(
    ts::guc_write_fails("demo.flag", "value"),
    "the injected allocation failure must surface"
  );
  // A live `RefMut` would make this borrow fail, and a real `siglongjmp`
  // would leave it live for every later call.
  assert!(ts::guc_store_unborrowed(), "store remained borrowed");
  ts::guc_store_clear();
}
