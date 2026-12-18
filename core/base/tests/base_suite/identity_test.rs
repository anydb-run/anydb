//! Stateless multi-node identity primitives shared by every lease table.

use core::mem::size_of;

use anydb_base::{LeaseOwnerId, NodeId};

#[test]
fn node_id_rejects_zero_and_keeps_nonzero() {
  assert!(NodeId::new(0).is_none());
  assert_eq!(NodeId::new(42).map(NodeId::get), Some(42));
  // The `NonZeroU64` niche keeps an absent owner free of a discriminator.
  assert_eq!(size_of::<Option<NodeId>>(), 8);
}

#[test]
fn generated_owner_identifier_is_nonzero_and_well_sized() {
  let owner = LeaseOwnerId::generate().expect("operating-system CSPRNG");
  assert_ne!(owner, LeaseOwnerId::new([0; 16]));
  assert_eq!(owner.as_bytes().len(), 16);
  assert_eq!(owner.get().len(), 16);
  // Hex formatting is 32 lowercase characters.
  assert_eq!(owner.to_string().len(), 32);
  assert_eq!(LeaseOwnerId::new([0xAB; 16]).to_string(), "ab".repeat(16));
}
