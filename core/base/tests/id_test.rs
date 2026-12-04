use anydb_base::{DatabaseId, PrivFlag, SchemaId, ScopeId, StorageEpoch, TableId, TenantId};

#[test]
fn tenant_id_reserves_system_zero() {
  assert!(TenantId::SYS.is_sys());
  assert_eq!(TenantId::SYS.get(), 0);
  assert!(TenantId::SYS.check_user().is_err());
  let user = TenantId::new(7);
  assert!(!user.is_sys());
  assert!(user.check_user().is_ok());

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
fn storage_epoch_advances_without_overflow() {
  assert_eq!(StorageEpoch::FIRST.get(), 1);
  assert_eq!(StorageEpoch::FIRST.advance().get(), 2);
  assert_eq!(StorageEpoch::new(u64::MAX).advance().get(), u64::MAX);
}

#[test]
fn priv_flag_compose() {
  let read = PrivFlag::SELECT | PrivFlag::REFERENCES;
  assert!(read.contains(PrivFlag::SELECT));
  assert!(read.contains(PrivFlag::REFERENCES));
  assert!(!read.contains(PrivFlag::INSERT));
  assert!(read.intersects(PrivFlag::REFERENCES));
  assert!(!read.is_empty());
  assert!(PrivFlag::NONE.is_empty());

  let granted = read | PrivFlag::INSERT;
  assert_eq!(granted.difference(PrivFlag::INSERT), read);
  assert_eq!(granted.intersection(read), read);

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
}
