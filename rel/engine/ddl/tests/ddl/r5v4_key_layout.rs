use anydb_base::{Error, OrgId, unbiject64};
use anydb_ddl::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_DB_HEAD_LEN, VALKEY_META_PREFIX_LEN, VALKEY_PREFIX,
  VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, VALKEY_VERSION_START_LEN, ValkeyDbHead,
  ValkeyDestroyScope, ValkeyDomain, parse_valkey_db_head, parse_valkey_destroy_scope,
  validate_valkey_destroy_range, valkey_db_end, valkey_db_end_stack, valkey_db_head,
  valkey_db_head_arr, valkey_gen_end, valkey_gen_end_stack, valkey_gen_prefix,
  valkey_gen_prefix_arr, valkey_gen_range, valkey_gen_range_stack, valkey_key_domain,
  valkey_meta_end, valkey_meta_end_arr, valkey_meta_key, valkey_meta_prefix,
  valkey_meta_prefix_arr, valkey_org_bounds, valkey_org_bounds_stack, valkey_org_end,
  valkey_org_end_stack, valkey_org_prefix, valkey_org_prefix_arr, valkey_version_bounds_stack,
  valkey_version_start_arr,
};

fn next_rand(state: &mut u64) -> u64 {
  *state = state
    .wrapping_mul(6_364_136_223_846_793_005)
    .wrapping_add(1_442_695_040_888_963_407);
  *state
}

fn rand_byte_li(state: &mut u64, len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    let val = (next_rand(state) >> 32) as u8;
    out.push(val);
  }
  out
}

#[test]
fn stack_encoders_match_vec_wrappers() {
  let max_biject = unbiject64(u64::MAX);
  for org in [1_u64, u64::MAX] {
    let oid = OrgId::new(org);
    let (os, oe) = valkey_org_bounds_stack(oid);
    assert_eq!(os.as_slice(), valkey_org_prefix_arr(oid).as_slice());
    assert_eq!(oe.as_slice(), valkey_org_end_stack(oid).as_slice());
    assert_eq!((os.to_vec(), oe.to_vec()), valkey_org_bounds(oid));

    for org_gen in [0_u64, 1, u64::MAX] {
      let (gs, ge) = valkey_gen_range_stack(oid, org_gen);
      assert_eq!(
        gs.as_slice(),
        valkey_gen_prefix_arr(oid, org_gen).as_slice()
      );
      assert_eq!(ge.as_slice(), valkey_gen_end_stack(oid, org_gen).as_slice());
      assert_eq!(
        (gs.to_vec(), ge.to_vec()),
        valkey_gen_range(oid.get(), org_gen)
      );

      for space in [VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, u8::MAX] {
        for db_id in [0_u64, 42, u64::MAX] {
          assert_eq!(
            valkey_db_head_arr(oid, org_gen, space, db_id).as_slice(),
            valkey_db_head(oid, org_gen, space, db_id).as_slice()
          );
          assert_eq!(
            valkey_db_end_stack(oid, org_gen, space, db_id).as_slice(),
            valkey_db_end(oid, org_gen, space, db_id).as_slice()
          );
          assert_eq!(
            valkey_meta_prefix_arr(oid, org_gen, space, db_id).as_slice(),
            valkey_meta_prefix(oid, org_gen, space, db_id).as_slice()
          );
          assert_eq!(
            valkey_meta_end_arr(oid, org_gen, space, db_id).as_slice(),
            valkey_meta_end(oid, org_gen, space, db_id).as_slice()
          );

          for version in [0_u64, 7, u64::MAX, max_biject] {
            let (vs, ve) = valkey_version_bounds_stack(oid, org_gen, space, db_id, version);
            assert_eq!(
              vs.as_slice(),
              valkey_version_start_arr(oid, org_gen, space, db_id, version).as_slice()
            );
            assert_eq!(vs.len(), VALKEY_VERSION_START_LEN);
            assert!(vs.as_slice() < ve.as_slice());
          }
        }
      }
    }
  }
}

#[test]
fn single_endpoint_constructors_match_stack_pairs() {
  for org in [1_u64, u64::MAX] {
    let oid = OrgId::new(org);
    assert_eq!(
      (valkey_org_prefix(oid), valkey_org_end(oid)),
      valkey_org_bounds(oid)
    );
    for org_gen in [0_u64, 1, u64::MAX] {
      assert_eq!(
        (
          valkey_gen_prefix(oid, org_gen),
          valkey_gen_end(oid, org_gen)
        ),
        valkey_gen_range(oid.get(), org_gen)
      );
      for space in [VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, u8::MAX] {
        for db_id in [0_u64, 42, u64::MAX] {
          assert_eq!(
            (
              valkey_db_head(oid, org_gen, space, db_id),
              valkey_db_end(oid, org_gen, space, db_id),
            ),
            (
              valkey_db_head_arr(oid, org_gen, space, db_id).to_vec(),
              valkey_db_end_stack(oid, org_gen, space, db_id).to_vec(),
            )
          );
        }
      }
    }
  }
}

#[test]
fn meta_keys_stay_within_binary_empty_and_0xff_tails() {
  let head = ValkeyDbHead::new(
    OrgId::new(u64::MAX),
    u64::MAX,
    VALKEY_SPACE_ROTATION,
    u64::MAX,
  );
  let encoded = head.encode();
  assert_eq!(encoded.len(), VALKEY_DB_HEAD_LEN);
  let (parsed_head, rest) = parse_valkey_db_head(&encoded).unwrap();
  assert_eq!(parsed_head, head);
  assert!(rest.is_empty());

  let mut state = 0x517c_c1b7_2722_0a95_u64;
  let mut payload_li = vec![
    Vec::new(),
    vec![0xFF],
    vec![0xFF; 16],
    vec![0x00, 0xFF, 0x00],
  ];
  for len in [1_usize, 7, 32, 128] {
    payload_li.push(rand_byte_li(&mut state, len));
  }

  for (idx, payload) in payload_li.iter().enumerate() {
    let hash8 = (idx as u64 + 1).to_be_bytes();
    let meta = valkey_meta_key(head, hash8, payload);
    assert!(meta >= valkey_meta_prefix(head.org_id, head.org_gen, head.space, head.db_id));
    assert!(meta < valkey_meta_end(head.org_id, head.org_gen, head.space, head.db_id));
    assert_eq!(meta_prefix_check(&meta), VALKEY_META_PREFIX_LEN);
  }
}

fn meta_prefix_check(key: &[u8]) -> usize {
  assert_eq!(key[0], VALKEY_PREFIX);
  VALKEY_META_PREFIX_LEN
}

#[test]
fn generations_spaces_dbs_and_versions_are_mutually_exclusive() {
  let o1 = OrgId::new(1);
  let o2 = OrgId::new(2);
  let (o1_start, o1_end) = valkey_org_bounds(o1);
  let (o2_start, o2_end) = valkey_org_bounds(o2);
  assert!(o1_end <= o2_start && o1_end < o2_end);

  let (g0_start, g0_end) = valkey_gen_range(o1.get(), 0);
  let (g1_start, g1_end) = valkey_gen_range(o1.get(), 1);
  assert!(g0_end <= g1_start && g0_start >= o1_start && g1_end <= o1_end);

  let head_g0_id = ValkeyDbHead::new(o1, 0, VALKEY_SPACE_IDENTITY, 9);
  let head_g1_id = ValkeyDbHead::new(o1, 1, VALKEY_SPACE_IDENTITY, 9);
  let key_g0 = valkey_meta_key(head_g0_id, [1; 8], b"same_user_key");
  let key_g1 = valkey_meta_key(head_g1_id, [1; 8], b"same_user_key");
  assert!(key_g0 >= g0_start && key_g0 < g0_end);
  assert!(!(key_g1 >= g0_start && key_g1 < g0_end));
  assert!(key_g1 >= g1_start && key_g1 < g1_end);

  let head_g0_rot = ValkeyDbHead::new(o1, 0, VALKEY_SPACE_ROTATION, 9);
  let db_id_start = valkey_db_head(o1, 0, VALKEY_SPACE_IDENTITY, 9);
  let db_id_end = valkey_db_end(o1, 0, VALKEY_SPACE_IDENTITY, 9);
  let db_rot_start = valkey_db_head(o1, 0, VALKEY_SPACE_ROTATION, 9);
  let db_rot_end = valkey_db_end(o1, 0, VALKEY_SPACE_ROTATION, 9);
  assert!(db_id_end <= db_rot_start);
  let key_rot = valkey_meta_key(head_g0_rot, [1; 8], b"same_user_key");
  assert!(key_rot >= db_rot_start && key_rot < db_rot_end);
  assert!(!(key_rot >= db_id_start && key_rot < db_id_end));

  let (v1_start, v1_end) = valkey_version_bounds_stack(o1, 0, VALKEY_SPACE_IDENTITY, 9, 100);
  let (v2_start, v2_end) = valkey_version_bounds_stack(o1, 0, VALKEY_SPACE_IDENTITY, 9, 101);
  assert!(v1_start.as_slice() < v1_end.as_slice());
  assert!(v1_end.as_slice() <= v2_start.as_slice());
  let mut row = v1_start.to_vec();
  row.push(b'f');
  assert!(row.as_slice() >= v1_start.as_slice() && row.as_slice() < v1_end.as_slice());
  assert!(!(row.as_slice() >= v2_start.as_slice() && row.as_slice() < v2_end.as_slice()));
}

#[test]
fn control_and_data_domains_are_disjoint_and_destroy_scope_validates() {
  assert!(SYS_VALKEY_DOMAIN_PREFIX.len() <= 2);
  assert_ne!(SYS_VALKEY_DOMAIN_PREFIX[0], VALKEY_PREFIX);
  assert_eq!(valkey_key_domain(b"SYS_VALKEY_LEGACY"), None);

  let mut control = SYS_VALKEY_DOMAIN_PREFIX.to_vec();
  control.extend_from_slice(b"DROP_TS");
  assert_eq!(valkey_key_domain(&control), Some(ValkeyDomain::Control));

  let (max_o_start, max_o_end) = valkey_org_bounds(OrgId::new(u64::MAX));
  assert_eq!(valkey_key_domain(&max_o_start), Some(ValkeyDomain::Data));
  assert!(!(control >= max_o_start && control < max_o_end));
  let mut control_end = SYS_VALKEY_DOMAIN_PREFIX.to_vec();
  control_end.extend_from_slice(b"DROP_TT");
  assert!(matches!(
    validate_valkey_destroy_range(&control, &control_end),
    Err(Error::Scope(
      "valkey destroy range does not target data domain"
    ))
  ));

  let oid = OrgId::new(10);
  let (o_start, o_end) = valkey_org_bounds(oid);
  assert_eq!(
    parse_valkey_destroy_scope(&o_start, &o_end).unwrap(),
    ValkeyDestroyScope::Org { org_id: oid }
  );

  let (g_start, g_end) = valkey_gen_range(oid.get(), 5);
  assert_eq!(
    parse_valkey_destroy_scope(&g_start, &g_end).unwrap(),
    ValkeyDestroyScope::OrgGen {
      org_id: oid,
      org_gen: 5,
    }
  );

  let d_start = valkey_db_head(oid, 5, 1, 77);
  let d_end = valkey_db_end(oid, 5, 1, 77);
  assert_eq!(
    parse_valkey_destroy_scope(&d_start, &d_end).unwrap(),
    ValkeyDestroyScope::Db {
      org_id: oid,
      org_gen: 5,
      space: 1,
      db_id: 77,
    }
  );

  let (v_start_arr, v_end_buf) = valkey_version_bounds_stack(oid, 5, 1, 77, u64::MAX);
  let v_start = v_start_arr.to_vec();
  let v_end = v_end_buf.to_vec();
  assert_eq!(
    parse_valkey_destroy_scope(&v_start, &v_end).unwrap(),
    ValkeyDestroyScope::Version {
      org_id: oid,
      org_gen: 5,
      space: 1,
      db_id: 77,
      version: u64::MAX,
    }
  );

  // Reject cross-generation / cross-org / mutated bounds.
  let (_, next_g_end) = valkey_gen_range(oid.get(), 6);
  assert!(matches!(
    validate_valkey_destroy_range(&g_start, &next_g_end),
    Err(Error::Scope(
      "valkey range is not the exact half-open interval"
    ))
  ));
  assert!(matches!(
    validate_valkey_destroy_range(&o_start, &valkey_org_bounds(OrgId::new(11)).1),
    Err(Error::Scope(
      "valkey range is not the exact half-open interval"
    ))
  ));
  let (zero_o_start, zero_o_end) = valkey_org_bounds(OrgId::new(0));
  assert!(matches!(
    validate_valkey_destroy_range(&zero_o_start, &zero_o_end),
    Err(Error::Scope("valkey range uses the reserved org"))
  ));
  let (meta_start, meta_end) = (
    valkey_meta_prefix(oid, 5, 0, 1),
    valkey_meta_end(oid, 5, 0, 1),
  );
  assert!(matches!(
    validate_valkey_destroy_range(&meta_start, &meta_end),
    Err(Error::Scope(
      "valkey range does not name an org, generation, database, or version"
    ))
  ));
}

#[test]
fn destroy_scope_rejects_unknown_space_on_db_and_version_intervals() {
  let oid = OrgId::new(10);
  let db_start = valkey_db_head(oid, 5, 2, 77);
  let db_end = valkey_db_end(oid, 5, 2, 77);
  assert!(matches!(
    parse_valkey_destroy_scope(&db_start, &db_end),
    Err(Error::Scope(
      "valkey range uses reserved org or unknown space"
    ))
  ));
  let (ver_start, ver_end) = valkey_version_bounds_stack(oid, 5, 2, 77, 12);
  assert!(matches!(
    parse_valkey_destroy_scope(ver_start.as_slice(), ver_end.as_slice()),
    Err(Error::Scope(
      "valkey range uses reserved org or unknown space"
    ))
  ));
}
