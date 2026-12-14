use anydb_base::{DatabaseId, PrivFlag, SchemaId, ScopeId, StorageEpoch, TableId, TenantId};

#[test]
fn tenant_zero_is_the_system_catalog_slot() {
  assert_eq!(TenantId::new(0).get(), 0);
  assert_eq!(TenantId::new(7).get(), 7);

  let db = DatabaseId::new(11);
  let schema = SchemaId::new(22);
  let table = TableId::new(33);
  let scope = ScopeId::new(44);
  assert_eq!(
    (db.get(), schema.get(), table.get(), scope.get()),
    (11, 22, 33, 44)
  );
}

#[test]
fn storage_epoch_starts_at_the_first_generation() {
  assert_eq!(StorageEpoch::FIRST.get(), 1);
  assert_eq!(StorageEpoch::new(u64::MAX).get(), u64::MAX);
}

#[test]
fn priv_flag_compose() {
  let read = PrivFlag::SELECT | PrivFlag::REFERENCES;
  assert!(read.contains(PrivFlag::SELECT));
  assert!(read.contains(PrivFlag::REFERENCES));
  assert!(!read.contains(PrivFlag::INSERT));
  assert!(!(read & PrivFlag::REFERENCES).is_empty());
  assert!(!read.is_empty());
  assert!(PrivFlag::NONE.is_empty());

  let granted = read | PrivFlag::INSERT;
  assert_eq!(granted & !PrivFlag::INSERT, read);
  assert_eq!(granted & read, read);

  let all = PrivFlag::ALL;
  assert!(all.contains(PrivFlag::USAGE));
  assert!(all.contains(PrivFlag::CREATE));
  assert!(all.contains(PrivFlag::CONNECT));
  assert!(all.contains(PrivFlag::SELECT));
  assert!(all.contains(PrivFlag::INSERT));
  assert!(all.contains(PrivFlag::UPDATE));
  assert!(all.contains(PrivFlag::DELETE));
  assert!(all.contains(PrivFlag::TRUNCATE));
  assert!(all.contains(PrivFlag::REFERENCES));
  assert!(all.contains(PrivFlag::TRIGGER));
  assert!(all.contains(PrivFlag::MAINTAIN));

  let mut mutable = PrivFlag::SELECT;
  mutable |= PrivFlag::UPDATE;
  mutable ^= PrivFlag::SELECT;
  assert_eq!(mutable, PrivFlag::UPDATE);
  mutable &= PrivFlag::ALL;
  assert!((!PrivFlag::ALL).is_empty());

  let bits = (PrivFlag::SELECT | PrivFlag::TRIGGER).bits();
  assert_eq!(
    PrivFlag::from_bits(bits),
    Some(PrivFlag::SELECT | PrivFlag::TRIGGER)
  );
  assert_eq!(PrivFlag::from_bits_truncate(bits | (1 << 31)).bits(), bits);
  assert_eq!(PrivFlag::from_bits(bits | (1 << 31)), None);
  assert!(read.intersects(PrivFlag::REFERENCES));
  assert!(!read.intersects(PrivFlag::INSERT));
}
