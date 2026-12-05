//! Stateless multi-node identity primitives shared by every lease table.

use anydb_base::{LeaseOwnerId, NodeId};

#[test]
fn node_id_rejects_zero_and_keeps_nonzero() {
  assert!(NodeId::new(0).is_none());
  assert!(NodeId::try_new(0).is_err());
  assert_eq!(NodeId::new(42).map(NodeId::get), Some(42));
  assert_eq!(NodeId::try_new(7).unwrap().get(), 7);
}

#[test]
fn generated_identifiers_are_nonzero_and_well_sized() {
  assert_ne!(NodeId::generate().get(), 0);

  let owner = LeaseOwnerId::generate();
  assert_ne!(owner, LeaseOwnerId::ZERO);
  assert_eq!(owner.as_bytes().len(), 16);
  assert_eq!(owner.get().len(), 16);
  // Hex formatting is 32 lowercase characters.
  assert_eq!(owner.to_string().len(), 32);
  assert_eq!(LeaseOwnerId::new([0xAB; 16]).to_string(), "ab".repeat(16));
}
