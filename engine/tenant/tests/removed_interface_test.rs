//! Interfaces deleted as dead code must not silently return.

#[test]
fn removed_renew_trait_and_snapshot_writer_stay_deleted() {
  let renew = include_str!("../src/auth/renew.rs");
  let write = include_str!("../src/tikv/write.rs");
  let lib = include_str!("../src/lib.rs");
  assert!(!renew.contains("LeaseRenewSpi"));
  assert!(!write.contains("put_snapshot"));
  assert!(!lib.contains("LeaseRenewSpi"));
  assert!(!lib.contains("put_snapshot"));
}
