use anydb_base::{Error, HandleKind, PhysExtent};

#[test]
fn handle_kind_tags_round_trip_and_reject_unknown() {
  assert_eq!(HandleKind::default(), HandleKind::IntHandle);
  for kind in [HandleKind::IntHandle, HandleKind::CommonHandle] {
    assert_eq!(HandleKind::from_u8(kind.to_u8()), Some(kind));
  }
  assert_eq!(HandleKind::IntHandle.to_u8(), 0);
  assert_eq!(HandleKind::CommonHandle.to_u8(), 1);
  assert_eq!(HandleKind::from_u8(2), None);
}

#[test]
fn phys_extent_rejects_inverted_interval() {
  assert_eq!(
    PhysExtent::new(10, 20).unwrap(),
    PhysExtent {
      start_phys_id: 10,
      end_phys_id: 20,
    }
  );
  let empty = PhysExtent::new(20, 20).unwrap();
  assert!(empty.is_empty());
  assert_eq!(empty.len(), 0);
  assert!(matches!(
    PhysExtent::new(21, 20),
    Err(Error::Scope("physical extent start exceeds end"))
  ));
}

#[test]
fn phys_extent_is_half_open_and_merges_adjacent_ranges() {
  let extent = PhysExtent::new(10, 20).unwrap();
  assert_eq!(extent.len(), 10);
  assert!(!extent.is_empty());
  assert!(extent.contains(10));
  assert!(extent.contains(19));
  assert!(!extent.contains(20));

  let next = PhysExtent::new(20, 30).unwrap();
  assert!(!extent.overlaps(next));
  assert_eq!(extent.merge(next), Some(PhysExtent::new(10, 30).unwrap()));

  let gap = PhysExtent::new(21, 30).unwrap();
  assert_eq!(extent.merge(gap), None);

  let inner = PhysExtent::new(12, 15).unwrap();
  assert!(extent.overlaps(inner));
  assert_eq!(extent.merge(inner), Some(extent));
}
