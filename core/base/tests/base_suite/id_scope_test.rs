use anydb_base::{
  Error, HandleKind, OrgId, PhysExtent, VALKEY_ADMIN_ORG_GEN, VALKEY_DB_HEAD_LEN,
  VALKEY_DEFAULT_ORG_GEN, VALKEY_GEN_PREFIX_LEN, VALKEY_ORG_PREFIX_LEN, VALKEY_PREFIX,
  VALKEY_VERSION_END_TAG, VALKEY_VERSION_START_LEN, VALKEY_VERSION_TAG, biject64,
  is_valkey_db_bounds, is_valkey_gen_range, is_valkey_org_bounds, is_valkey_version_bounds,
  unbiject64, valkey_db_bounds_stack, valkey_db_head_arr, valkey_gen_range_stack,
  valkey_org_bounds_stack, valkey_version_bounds_stack,
};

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

#[test]
fn valkey_db_head_layout_matches_the_store() {
  let head = valkey_db_head_arr(OrgId::new(7), 99, 1, 42);
  assert_eq!(head.len(), VALKEY_DB_HEAD_LEN);
  assert_eq!(head[0], VALKEY_PREFIX);
  assert_eq!(&head[1..9], &7_u64.to_be_bytes());
  assert_eq!(&head[9..17], &99_u64.to_be_bytes());
  assert_eq!(head[17], 1);
  assert_eq!(&head[18..26], &42_u64.to_be_bytes());
}

#[test]
fn valkey_version_bounds_encode_the_shared_biject_key() {
  let org = OrgId::new(9);
  for version in [0_u64, 1, 11, u64::MAX] {
    let (start, end) = valkey_version_bounds_stack(org, 12, 0, 5, version);
    let key = biject64(version);
    assert_eq!(start.len(), VALKEY_VERSION_START_LEN);
    assert_eq!(start[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_TAG);
    assert_eq!(&start[VALKEY_DB_HEAD_LEN + 1..], &key.to_be_bytes());
    assert_eq!(&end[..VALKEY_DB_HEAD_LEN], &start[..VALKEY_DB_HEAD_LEN]);
    assert!(start.as_slice() < end.as_slice());
    assert!(is_valkey_version_bounds(&start, &end));
    if key == u64::MAX {
      assert_eq!(end.len(), VALKEY_DB_HEAD_LEN + 1);
      assert_eq!(end[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_END_TAG);
    } else {
      assert_eq!(end[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_TAG);
      assert_eq!(&end[VALKEY_DB_HEAD_LEN + 1..], &(key + 1).to_be_bytes());
    }
  }
}

#[test]
fn valkey_version_bounds_handle_the_biject_maximum() {
  let version = unbiject64(u64::MAX);
  let (start, end) =
    valkey_version_bounds_stack(OrgId::new(1), VALKEY_DEFAULT_ORG_GEN, 0, 0, version);
  assert_eq!(&start[VALKEY_DB_HEAD_LEN + 1..], &u64::MAX.to_be_bytes());
  assert_eq!(end.len(), VALKEY_DB_HEAD_LEN + 1);
  assert_eq!(end[VALKEY_DB_HEAD_LEN], VALKEY_VERSION_END_TAG);
  assert!(is_valkey_version_bounds(&start, &end));
  assert!(!is_valkey_version_bounds(&start, &start));
}

#[test]
fn valkey_version_validation_rejects_cross_package_drift() {
  let (start, end) = valkey_version_bounds_stack(OrgId::new(3), 2, 0, 1, 4);
  let mut wrong_end = end.to_vec();
  let last = wrong_end.len() - 1;
  wrong_end[last] ^= 1;
  assert!(!is_valkey_version_bounds(&start, &wrong_end));

  let mut wrong_tag = start;
  wrong_tag[VALKEY_DB_HEAD_LEN] = b'M';
  assert!(!is_valkey_version_bounds(&wrong_tag, &end));
  assert!(!is_valkey_version_bounds(&start[..start.len() - 1], &end));
}

#[test]
fn org_gen_and_database_bounds_are_contiguous() {
  let org = OrgId::new(5);
  let (tstart, tend) = valkey_org_bounds_stack(org);
  assert_eq!(tstart.len(), VALKEY_ORG_PREFIX_LEN);
  assert!(is_valkey_org_bounds(&tstart, &tend));
  let (next_tstart, _) = valkey_org_bounds_stack(OrgId::new(6));
  assert_eq!(tend.as_slice(), next_tstart.as_slice());

  let (gstart, gend) = valkey_gen_range_stack(org, 7);
  assert_eq!(gstart.len(), VALKEY_GEN_PREFIX_LEN);
  assert!(is_valkey_gen_range(&gstart, &gend));
  let (next_gstart, _) = valkey_gen_range_stack(org, 8);
  assert_eq!(gend.as_slice(), next_gstart.as_slice());

  let (prev_gstart, prev_gend) = valkey_gen_range_stack(org, VALKEY_ADMIN_ORG_GEN - 1);
  assert!(is_valkey_gen_range(&prev_gstart, &prev_gend));
  let (last_gstart, last_gend) = valkey_gen_range_stack(org, VALKEY_ADMIN_ORG_GEN);
  assert_eq!(prev_gend.as_slice(), last_gstart.as_slice());
  assert_eq!(last_gend.as_slice(), tend.as_slice());
  assert!(!is_valkey_gen_range(&last_gstart, &last_gend));

  let (db_start, db_end) = valkey_db_bounds_stack(org, 7, 0, u64::MAX);
  assert_eq!(db_start.len(), VALKEY_DB_HEAD_LEN);
  let mut want_space1_prefix = valkey_gen_range_stack(org, 7).0.to_vec();
  want_space1_prefix.push(1);
  assert_eq!(db_end.as_slice(), want_space1_prefix.as_slice());
  assert!(db_end.as_slice() < valkey_db_head_arr(org, 7, 1, 0).as_slice());
  assert!(is_valkey_db_bounds(&db_start, &db_end));

  let (rot_start, rot_end) = valkey_db_bounds_stack(org, 7, 1, u64::MAX);
  assert!(rot_end.as_slice() < gend.as_slice());
  assert!(is_valkey_db_bounds(&rot_start, &rot_end));

  let (last_db_start, last_db_end) = valkey_db_bounds_stack(org, 7, u8::MAX, u64::MAX);
  assert_eq!(last_db_end.as_slice(), gend.as_slice());
  assert!(!is_valkey_db_bounds(&last_db_start, &last_db_end));
  assert!(!is_valkey_db_bounds(&db_start, &db_end[..db_end.len() - 1]));
}
