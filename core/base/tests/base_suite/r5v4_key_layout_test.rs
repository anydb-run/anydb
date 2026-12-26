use anydb_base::{
  Error, OrgId, SYS_VALKEY_DOMAIN_PREFIX, VALKEY_ADMIN_ORG_GEN, VALKEY_DB_HEAD_LEN,
  VALKEY_META_PREFIX_LEN, VALKEY_PREFIX, VALKEY_SEARCH_META_TAG, VALKEY_SPACE_ADMIN,
  VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, VALKEY_SUB_PREFIX_LEN, VALKEY_VERSION_START_LEN,
  ValkeyDbHead, ValkeyDestroyScope, ValkeyDomain, ValkeyKeyKind, parse_valkey_data_key,
  parse_valkey_db_head, parse_valkey_destroy_scope, unbiject64, validate_valkey_destroy_range,
  valkey_db_bounds, valkey_db_bounds_stack, valkey_db_end, valkey_db_end_stack, valkey_db_head,
  valkey_db_head_arr, valkey_gen_end, valkey_gen_end_stack, valkey_gen_prefix,
  valkey_gen_prefix_arr, valkey_gen_range, valkey_gen_range_stack, valkey_key_domain,
  valkey_meta_end, valkey_meta_end_arr, valkey_meta_key, valkey_meta_prefix,
  valkey_meta_prefix_arr, valkey_org_bounds, valkey_org_bounds_stack, valkey_org_end,
  valkey_org_end_stack, valkey_org_prefix, valkey_org_prefix_arr, valkey_sub_end,
  valkey_sub_end_stack, valkey_sub_key, valkey_sub_prefix, valkey_sub_prefix_arr,
  valkey_version_bounds, valkey_version_bounds_stack, valkey_version_end, valkey_version_end_stack,
  valkey_version_start, valkey_version_start_arr,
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
      assert_eq!((gs.to_vec(), ge.to_vec()), valkey_gen_range(oid, org_gen));

      for space in [VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, u8::MAX] {
        for db_id in [0_u64, 42, u64::MAX] {
          let (ds, de) = valkey_db_bounds_stack(oid, org_gen, space, db_id);
          assert_eq!(
            ds.as_slice(),
            valkey_db_head_arr(oid, org_gen, space, db_id).as_slice()
          );
          assert_eq!(
            de.as_slice(),
            valkey_db_end_stack(oid, org_gen, space, db_id).as_slice()
          );
          assert_eq!(
            (ds.to_vec(), de.to_vec()),
            valkey_db_bounds(oid, org_gen, space, db_id)
          );
          assert_eq!(
            valkey_meta_prefix_arr(oid, org_gen, space, db_id).as_slice(),
            valkey_meta_prefix(oid, org_gen, space, db_id).as_slice()
          );
          assert_eq!(
            valkey_meta_end_arr(oid, org_gen, space, db_id).as_slice(),
            valkey_meta_end(oid, org_gen, space, db_id).as_slice()
          );

          let head = ValkeyDbHead::new(oid, org_gen, space, db_id);
          for version in [0_u64, 7, u64::MAX, max_biject] {
            let (vs, ve) = valkey_version_bounds_stack(oid, org_gen, space, db_id, version);
            assert_eq!(
              vs.as_slice(),
              valkey_version_start_arr(oid, org_gen, space, db_id, version).as_slice()
            );
            assert_eq!(
              ve.as_slice(),
              valkey_version_end_stack(oid, org_gen, space, db_id, version).as_slice()
            );
            assert_eq!(
              (vs.to_vec(), ve.to_vec()),
              valkey_version_bounds(oid, org_gen, space, db_id, version)
            );
            assert_eq!(
              valkey_sub_prefix_arr(head, version, b'f').as_slice(),
              valkey_sub_prefix(head, version, b'f').as_slice()
            );
            assert_eq!(
              valkey_sub_end_stack(head, version, b'f').as_slice(),
              valkey_sub_end(head, version, b'f').as_slice()
            );
          }
        }
      }
    }
  }
}

#[test]
fn single_endpoint_constructors_match_strinc_pairs() {
  let max_biject = unbiject64(u64::MAX);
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
        valkey_gen_range(oid, org_gen)
      );
      for space in [VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, u8::MAX] {
        for db_id in [0_u64, 42, u64::MAX] {
          assert_eq!(
            (
              valkey_db_head(oid, org_gen, space, db_id),
              valkey_db_end(oid, org_gen, space, db_id),
            ),
            valkey_db_bounds(oid, org_gen, space, db_id)
          );
          for version in [0_u64, 7, u64::MAX, max_biject] {
            assert_eq!(
              (
                valkey_version_start(oid, org_gen, space, db_id, version),
                valkey_version_end(oid, org_gen, space, db_id, version),
              ),
              valkey_version_bounds(oid, org_gen, space, db_id, version)
            );
          }
        }
      }
    }
  }
}

#[test]
fn data_keys_round_trip_with_binary_empty_and_0xff_tails() {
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
    assert_eq!(
      parse_valkey_data_key(&meta),
      Some((
        head,
        ValkeyKeyKind::Meta {
          hash: hash8,
          key: payload.as_slice(),
        }
      ))
    );

    let mut search = head.encode().to_vec();
    search.push(VALKEY_SEARCH_META_TAG);
    search.extend_from_slice(payload);
    assert_eq!(
      parse_valkey_data_key(&search),
      Some((
        head,
        ValkeyKeyKind::SearchMeta {
          payload: payload.as_slice(),
        }
      ))
    );

    let version = if idx % 2 == 0 {
      u64::MAX
    } else {
      unbiject64(u64::MAX)
    };
    for sub_tag in [0_u8, b'f', b'e', 0xFF] {
      let sub = valkey_sub_key(head, version, sub_tag, payload);
      let prefix = valkey_sub_prefix(head, version, sub_tag);
      let end = valkey_sub_end(head, version, sub_tag);
      assert_eq!(prefix.len(), VALKEY_SUB_PREFIX_LEN);
      assert_eq!(meta_prefix_check(&meta), VALKEY_META_PREFIX_LEN);
      assert_eq!(
        valkey_version_start(head.org_id, head.org_gen, head.space, head.db_id, version).len(),
        VALKEY_VERSION_START_LEN
      );
      assert!(sub >= prefix && sub < end);
      assert_eq!(
        parse_valkey_data_key(&sub),
        Some((
          head,
          ValkeyKeyKind::Version {
            version,
            sub_tag,
            entry: payload.as_slice(),
          }
        ))
      );
    }
  }
}

fn meta_prefix_check(key: &[u8]) -> usize {
  assert_eq!(key[0], VALKEY_PREFIX);
  VALKEY_META_PREFIX_LEN
}

#[test]
fn generations_spaces_dbs_versions_and_subtags_are_mutually_exclusive() {
  let o1 = OrgId::new(1);
  let o2 = OrgId::new(2);
  let (o1_start, o1_end) = valkey_org_bounds(o1);
  let (o2_start, o2_end) = valkey_org_bounds(o2);
  assert!(o1_end <= o2_start && o1_end < o2_end);

  let (g0_start, g0_end) = valkey_gen_range(o1, 0);
  let (g1_start, g1_end) = valkey_gen_range(o1, 1);
  assert!(g0_end <= g1_start && g0_start >= o1_start && g1_end <= o1_end);

  let head_g0_id = ValkeyDbHead::new(o1, 0, VALKEY_SPACE_IDENTITY, 9);
  let head_g1_id = ValkeyDbHead::new(o1, 1, VALKEY_SPACE_IDENTITY, 9);
  let key_g0 = valkey_meta_key(head_g0_id, [1; 8], b"same_user_key");
  let key_g1 = valkey_meta_key(head_g1_id, [1; 8], b"same_user_key");
  assert!(key_g0 >= g0_start && key_g0 < g0_end);
  assert!(!(key_g1 >= g0_start && key_g1 < g0_end));
  assert!(key_g1 >= g1_start && key_g1 < g1_end);

  let head_g0_rot = ValkeyDbHead::new(o1, 0, VALKEY_SPACE_ROTATION, 9);
  let (db_id_start, db_id_end) = valkey_db_bounds(o1, 0, VALKEY_SPACE_IDENTITY, 9);
  let (db_rot_start, db_rot_end) = valkey_db_bounds(o1, 0, VALKEY_SPACE_ROTATION, 9);
  assert!(db_id_end <= db_rot_start);
  let key_rot = valkey_meta_key(head_g0_rot, [1; 8], b"same_user_key");
  assert!(key_rot >= db_rot_start && key_rot < db_rot_end);
  assert!(!(key_rot >= db_id_start && key_rot < db_id_end));

  let (v1_start, v1_end) = valkey_version_bounds(o1, 0, VALKEY_SPACE_IDENTITY, 9, 100);
  let (v2_start, v2_end) = valkey_version_bounds(o1, 0, VALKEY_SPACE_IDENTITY, 9, 101);
  let k_v1 = valkey_sub_key(head_g0_id, 100, b'f', b"a");
  let k_v2 = valkey_sub_key(head_g0_id, 101, b'f', b"a");
  assert!(k_v1 >= v1_start && k_v1 < v1_end);
  assert!(!(k_v1 >= v2_start && k_v1 < v2_end));
  assert!(k_v2 >= v2_start && k_v2 < v2_end);

  let s0_end = valkey_sub_end(head_g0_id, 100, b'e');
  let s1_start = valkey_sub_prefix(head_g0_id, 100, b'f');
  assert!(s0_end <= s1_start);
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

  let (g_start, g_end) = valkey_gen_range(oid, 5);
  assert_eq!(
    parse_valkey_destroy_scope(&g_start, &g_end).unwrap(),
    ValkeyDestroyScope::OrgGen {
      org_id: oid,
      org_gen: 5,
    }
  );

  let (d_start, d_end) = valkey_db_bounds(oid, 5, 1, 77);
  assert_eq!(
    parse_valkey_destroy_scope(&d_start, &d_end).unwrap(),
    ValkeyDestroyScope::Db {
      org_id: oid,
      org_gen: 5,
      space: 1,
      db_id: 77,
    }
  );

  let (v_start, v_end) = valkey_version_bounds(oid, 5, 1, 77, u64::MAX);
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
  let (_, next_g_end) = valkey_gen_range(oid, 6);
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

  let admin_head = ValkeyDbHead::new(oid, VALKEY_ADMIN_ORG_GEN, VALKEY_SPACE_ADMIN, 0);
  let admin_meta = valkey_meta_key(admin_head, [7; 8], b"group");
  assert_eq!(
    parse_valkey_data_key(&admin_meta),
    Some((
      admin_head,
      ValkeyKeyKind::Meta {
        hash: [7; 8],
        key: b"group".as_slice(),
      }
    ))
  );
  assert!(!(admin_meta >= g_start && admin_meta < g_end));
  let (admin_gen_start, admin_gen_end) = valkey_gen_range(oid, VALKEY_ADMIN_ORG_GEN);
  assert!(matches!(
    validate_valkey_destroy_range(&admin_gen_start, &admin_gen_end),
    Err(Error::Scope("valkey range targets admin generation"))
  ));
  let (admin_db_start, admin_db_end) =
    valkey_db_bounds(oid, VALKEY_ADMIN_ORG_GEN, VALKEY_SPACE_ADMIN, 0);
  assert!(matches!(
    validate_valkey_destroy_range(&admin_db_start, &admin_db_end),
    Err(Error::Scope("valkey range targets admin generation"))
  ));
  let (admin_v_start, admin_v_end) =
    valkey_version_bounds(oid, VALKEY_ADMIN_ORG_GEN, VALKEY_SPACE_ADMIN, 0, 12);
  assert!(matches!(
    parse_valkey_destroy_scope(&admin_v_start, &admin_v_end),
    Err(Error::Scope("valkey range targets admin generation"))
  ));
}

#[test]
fn destroy_scope_rejects_admin_space_and_generation_on_every_interval() {
  let oid = OrgId::new(10);
  let normal_gen = 5;

  let (admin_g_start, admin_g_end) = valkey_gen_range(oid, VALKEY_ADMIN_ORG_GEN);
  assert!(matches!(
    parse_valkey_destroy_scope(&admin_g_start, &admin_g_end),
    Err(Error::Scope("valkey range targets admin generation"))
  ));
  let (normal_g_start, normal_g_end) = valkey_gen_range(oid, normal_gen);
  assert_eq!(
    parse_valkey_destroy_scope(&normal_g_start, &normal_g_end).unwrap(),
    ValkeyDestroyScope::OrgGen {
      org_id: oid,
      org_gen: normal_gen,
    }
  );

  for (org_gen, space, want) in [
    (
      VALKEY_ADMIN_ORG_GEN,
      VALKEY_SPACE_IDENTITY,
      "valkey range targets admin generation",
    ),
    (
      VALKEY_ADMIN_ORG_GEN,
      VALKEY_SPACE_ROTATION,
      "valkey range targets admin generation",
    ),
    (
      VALKEY_ADMIN_ORG_GEN,
      VALKEY_SPACE_ADMIN,
      "valkey range targets admin generation",
    ),
    (
      normal_gen,
      VALKEY_SPACE_ADMIN,
      "valkey range targets non-business space",
    ),
  ] {
    let (db_start, db_end) = valkey_db_bounds(oid, org_gen, space, 77);
    assert!(
      matches!(
        parse_valkey_destroy_scope(&db_start, &db_end),
        Err(Error::Scope(msg)) if msg == want
      ),
      "db gen {org_gen} space {space}"
    );
    let (ver_start, ver_end) = valkey_version_bounds(oid, org_gen, space, 77, 12);
    assert!(
      matches!(
        parse_valkey_destroy_scope(&ver_start, &ver_end),
        Err(Error::Scope(msg)) if msg == want
      ),
      "version gen {org_gen} space {space}"
    );
  }

  for space in [VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION] {
    let (db_start, db_end) = valkey_db_bounds(oid, normal_gen, space, 77);
    assert_eq!(
      parse_valkey_destroy_scope(&db_start, &db_end).unwrap(),
      ValkeyDestroyScope::Db {
        org_id: oid,
        org_gen: normal_gen,
        space,
        db_id: 77,
      }
    );
    let (ver_start, ver_end) = valkey_version_bounds(oid, normal_gen, space, 77, 12);
    assert_eq!(
      parse_valkey_destroy_scope(&ver_start, &ver_end).unwrap(),
      ValkeyDestroyScope::Version {
        org_id: oid,
        org_gen: normal_gen,
        space,
        db_id: 77,
        version: 12,
      }
    );
  }

  let (org_start, org_end) = valkey_org_bounds(oid);
  assert_eq!(
    parse_valkey_destroy_scope(&org_start, &org_end).unwrap(),
    ValkeyDestroyScope::Org { org_id: oid }
  );
  let (zero_org_start, zero_org_end) = valkey_org_bounds(OrgId::new(0));
  assert!(matches!(
    parse_valkey_destroy_scope(&zero_org_start, &zero_org_end),
    Err(Error::Scope("valkey range uses the reserved org"))
  ));
}
