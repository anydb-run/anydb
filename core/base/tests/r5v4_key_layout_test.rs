use anydb_base::{
  SYS_VALKEY_DOMAIN_PREFIX, TenantId, VALKEY_DB_HEAD_LEN, VALKEY_META_PREFIX_LEN, VALKEY_PREFIX,
  VALKEY_SEARCH_META_TAG, VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, VALKEY_SUB_PREFIX_LEN,
  VALKEY_VERSION_START_LEN, ValkeyDbHead, ValkeyDestroyScope, ValkeyDomain, ValkeyKeyKind,
  parse_valkey_data_key, parse_valkey_db_head, parse_valkey_destroy_scope, unbiject64,
  valkey_db_bounds, valkey_db_end, valkey_db_head, valkey_gen_end, valkey_gen_prefix,
  valkey_gen_range, valkey_key_domain, valkey_meta_end, valkey_meta_key, valkey_meta_prefix,
  valkey_sub_end, valkey_sub_key, valkey_sub_prefix, valkey_tenant_bounds, valkey_tenant_end,
  valkey_tenant_prefix, valkey_version_bounds, valkey_version_end, valkey_version_start,
  validate_valkey_destroy_range,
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
fn single_endpoint_constructors_match_strinc_pairs() {
  let max_biject = unbiject64(u64::MAX);
  for tenant in [1_u64, u64::MAX] {
    let tid = TenantId::new(tenant);
    assert_eq!(
      (valkey_tenant_prefix(tid), valkey_tenant_end(tid)),
      valkey_tenant_bounds(tid)
    );
    for tenant_gen in [0_u64, 1, u64::MAX] {
      assert_eq!(
        (valkey_gen_prefix(tid, tenant_gen), valkey_gen_end(tid, tenant_gen)),
        valkey_gen_range(tid, tenant_gen)
      );
      for space in [VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, u8::MAX] {
        for db_id in [0_u64, 42, u64::MAX] {
          assert_eq!(
            (
              valkey_db_head(tid, tenant_gen, space, db_id),
              valkey_db_end(tid, tenant_gen, space, db_id),
            ),
            valkey_db_bounds(tid, tenant_gen, space, db_id)
          );
          for version in [0_u64, 7, u64::MAX, max_biject] {
            assert_eq!(
              (
                valkey_version_start(tid, tenant_gen, space, db_id, version),
                valkey_version_end(tid, tenant_gen, space, db_id, version),
              ),
              valkey_version_bounds(tid, tenant_gen, space, db_id, version)
            );
          }
        }
      }
    }
  }
}

#[test]
fn data_keys_round_trip_with_binary_empty_and_0xff_tails() {
  let head = ValkeyDbHead::new(TenantId::new(u64::MAX), u64::MAX, VALKEY_SPACE_ROTATION, u64::MAX);
  let encoded = head.encode();
  assert_eq!(encoded.len(), VALKEY_DB_HEAD_LEN);
  let (parsed_head, rest) = parse_valkey_db_head(&encoded).unwrap();
  assert_eq!(parsed_head, head);
  assert!(rest.is_empty());

  let mut state = 0x517c_c1b7_2722_0a95_u64;
  let mut payload_li = vec![Vec::new(), vec![0xFF], vec![0xFF; 16], vec![0x00, 0xFF, 0x00]];
  for len in [1_usize, 7, 32, 128] {
    payload_li.push(rand_byte_li(&mut state, len));
  }

  for (idx, payload) in payload_li.iter().enumerate() {
    let hash8 = (idx as u64 + 1).to_be_bytes();
    let meta = valkey_meta_key(head, hash8, payload);
    assert!(meta >= valkey_meta_prefix(head.tenant_id, head.tenant_gen, head.space, head.db_id));
    assert!(meta < valkey_meta_end(head.tenant_id, head.tenant_gen, head.space, head.db_id));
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

    let version = if idx % 2 == 0 { u64::MAX } else { unbiject64(u64::MAX) };
    for sub_tag in [0_u8, b'f', b'e', 0xFF] {
      let sub = valkey_sub_key(head, version, sub_tag, payload);
      let prefix = valkey_sub_prefix(head, version, sub_tag);
      let end = valkey_sub_end(head, version, sub_tag);
      assert_eq!(prefix.len(), VALKEY_SUB_PREFIX_LEN);
      assert_eq!(meta_prefix_check(&meta), VALKEY_META_PREFIX_LEN);
      assert_eq!(valkey_version_start(head.tenant_id, head.tenant_gen, head.space, head.db_id, version).len(), VALKEY_VERSION_START_LEN);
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
  let t1 = TenantId::new(1);
  let t2 = TenantId::new(2);
  let (t1_start, t1_end) = valkey_tenant_bounds(t1);
  let (t2_start, t2_end) = valkey_tenant_bounds(t2);
  assert!(t1_end <= t2_start && t1_end < t2_end);

  let (g0_start, g0_end) = valkey_gen_range(t1, 0);
  let (g1_start, g1_end) = valkey_gen_range(t1, 1);
  assert!(g0_end <= g1_start && g0_start >= t1_start && g1_end <= t1_end);

  let head_g0_id = ValkeyDbHead::new(t1, 0, VALKEY_SPACE_IDENTITY, 9);
  let head_g1_id = ValkeyDbHead::new(t1, 1, VALKEY_SPACE_IDENTITY, 9);
  let key_g0 = valkey_meta_key(head_g0_id, [1; 8], b"same_user_key");
  let key_g1 = valkey_meta_key(head_g1_id, [1; 8], b"same_user_key");
  assert!(key_g0 >= g0_start && key_g0 < g0_end);
  assert!(!(key_g1 >= g0_start && key_g1 < g0_end));
  assert!(key_g1 >= g1_start && key_g1 < g1_end);

  let head_g0_rot = ValkeyDbHead::new(t1, 0, VALKEY_SPACE_ROTATION, 9);
  let (db_id_start, db_id_end) = valkey_db_bounds(t1, 0, VALKEY_SPACE_IDENTITY, 9);
  let (db_rot_start, db_rot_end) = valkey_db_bounds(t1, 0, VALKEY_SPACE_ROTATION, 9);
  assert!(db_id_end <= db_rot_start);
  let key_rot = valkey_meta_key(head_g0_rot, [1; 8], b"same_user_key");
  assert!(key_rot >= db_rot_start && key_rot < db_rot_end);
  assert!(!(key_rot >= db_id_start && key_rot < db_id_end));

  let (v1_start, v1_end) = valkey_version_bounds(t1, 0, VALKEY_SPACE_IDENTITY, 9, 100);
  let (v2_start, v2_end) = valkey_version_bounds(t1, 0, VALKEY_SPACE_IDENTITY, 9, 101);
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
  let mut control = SYS_VALKEY_DOMAIN_PREFIX.to_vec();
  control.extend_from_slice(b"DROP_TS");
  assert_eq!(valkey_key_domain(&control), Some(ValkeyDomain::Control));

  let (max_t_start, max_t_end) = valkey_tenant_bounds(TenantId::new(u64::MAX));
  assert_eq!(valkey_key_domain(&max_t_start), Some(ValkeyDomain::Data));
  assert!(!(control >= max_t_start && control < max_t_end));
  assert!(validate_valkey_destroy_range(&control, b"SYS_VALKEY_DROP_TT").is_err());

  let tid = TenantId::new(10);
  let (t_start, t_end) = valkey_tenant_bounds(tid);
  assert_eq!(
    parse_valkey_destroy_scope(&t_start, &t_end).unwrap(),
    ValkeyDestroyScope::Tenant { tenant_id: tid }
  );

  let (g_start, g_end) = valkey_gen_range(tid, 5);
  assert_eq!(
    parse_valkey_destroy_scope(&g_start, &g_end).unwrap(),
    ValkeyDestroyScope::TenantGen {
      tenant_id: tid,
      tenant_gen: 5,
    }
  );

  let (d_start, d_end) = valkey_db_bounds(tid, 5, 1, 77);
  assert_eq!(
    parse_valkey_destroy_scope(&d_start, &d_end).unwrap(),
    ValkeyDestroyScope::Db {
      tenant_id: tid,
      tenant_gen: 5,
      space: 1,
      db_id: 77,
    }
  );

  let (v_start, v_end) = valkey_version_bounds(tid, 5, 1, 77, u64::MAX);
  assert_eq!(
    parse_valkey_destroy_scope(&v_start, &v_end).unwrap(),
    ValkeyDestroyScope::Version {
      tenant_id: tid,
      tenant_gen: 5,
      space: 1,
      db_id: 77,
      version: u64::MAX,
    }
  );

  // Reject cross-generation / cross-tenant / mutated bounds.
  let (_, next_g_end) = valkey_gen_range(tid, 6);
  assert!(validate_valkey_destroy_range(&g_start, &next_g_end).is_err());
  assert!(validate_valkey_destroy_range(&t_start, &valkey_tenant_bounds(TenantId::new(11)).1).is_err());
  let (zero_t_start, zero_t_end) = valkey_tenant_bounds(TenantId::new(0));
  assert!(validate_valkey_destroy_range(&zero_t_start, &zero_t_end).is_err());
  let (meta_start, meta_end) = (
    valkey_meta_prefix(tid, 5, 0, 1),
    valkey_meta_end(tid, 5, 0, 1),
  );
  assert!(validate_valkey_destroy_range(&meta_start, &meta_end).is_err());
}
