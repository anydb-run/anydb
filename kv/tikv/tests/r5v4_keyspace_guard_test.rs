use anydb_base::{
  KeyspaceId, OrgId, SYS_VALKEY_DOMAIN_PREFIX, VALKEY_ADMIN_ORG_GEN, VALKEY_PREFIX,
  VALKEY_VERSION_TAG, biject64, valkey_db_bounds, valkey_gen_range, valkey_meta_end,
  valkey_meta_prefix, valkey_org_bounds,
};
use anydb_kv::KeyspaceCodec;

const MIN_PHYSICAL_TABLE_ID: i64 = 1024;

fn codec() -> KeyspaceCodec {
  let id = KeyspaceId::new(7).expect("keyspace id inside the 24-bit space");
  KeyspaceCodec::new(id, "ks_7")
}

fn physical_range(codec: &KeyspaceCodec, start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
  (codec.pack_key(start), codec.pack_key(end))
}

#[test]
fn destroy_accepts_generation_and_max_org_bounds() {
  let codec = codec();
  for org in [1_u64, u64::MAX] {
    let oid = OrgId::new(org);
    let (o_start, o_end) =
      physical_range(&codec, &valkey_org_bounds(oid).0, &valkey_org_bounds(oid).1);
    codec
      .validate_unsafe_destroy_range(&o_start, &o_end, MIN_PHYSICAL_TABLE_ID)
      .expect("org range including u64::MAX must be allowed");

    for org_gen in [0_u64, 42, VALKEY_ADMIN_ORG_GEN - 1] {
      let (start, end) = valkey_gen_range(oid, org_gen);
      let (p_start, p_end) = physical_range(&codec, &start, &end);
      codec
        .validate_unsafe_destroy_range(&p_start, &p_end, MIN_PHYSICAL_TABLE_ID)
        .expect("single org generation range must be allowed");
    }
  }
}

#[test]
fn destroy_rejects_control_domain_and_cross_gen_or_legacy_ranges() {
  let codec = codec();
  let mut ctrl_start = SYS_VALKEY_DOMAIN_PREFIX.to_vec();
  ctrl_start.extend_from_slice(b"DROP_TS");
  let mut ctrl_end = SYS_VALKEY_DOMAIN_PREFIX.to_vec();
  ctrl_end.extend_from_slice(b"DROP_TT");
  let (p_ctrl_start, p_ctrl_end) = physical_range(&codec, &ctrl_start, &ctrl_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_ctrl_start, &p_ctrl_end, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );

  let oid = OrgId::new(9);
  // Reject the reserved Valkey admin generation (u64::MAX).
  let (admin_s, admin_e) = valkey_gen_range(oid, VALKEY_ADMIN_ORG_GEN);
  let (p_admin_s, p_admin_e) = physical_range(&codec, &admin_s, &admin_e);
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_admin_s, &p_admin_e, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );

  let (g0_start, _) = valkey_gen_range(oid, 0);
  let (_, g1_end) = valkey_gen_range(oid, 1);
  let (p_s, p_e) = physical_range(&codec, &g0_start, &g1_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_s, &p_e, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );

  // Reject legacy pre-r5v4 18-byte db bounds and 27-byte version bounds.
  let mut legacy_db_start = vec![VALKEY_PREFIX];
  legacy_db_start.extend_from_slice(&9_u64.to_be_bytes());
  legacy_db_start.push(0);
  legacy_db_start.extend_from_slice(&1_u64.to_be_bytes());
  let mut legacy_db_end = vec![VALKEY_PREFIX];
  legacy_db_end.extend_from_slice(&9_u64.to_be_bytes());
  legacy_db_end.push(0);
  legacy_db_end.extend_from_slice(&2_u64.to_be_bytes());
  let (p_lds, p_lde) = physical_range(&codec, &legacy_db_start, &legacy_db_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_lds, &p_lde, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );

  let mut legacy_ver_start = legacy_db_start;
  legacy_ver_start.push(VALKEY_VERSION_TAG);
  legacy_ver_start.extend_from_slice(&biject64(1).to_be_bytes());
  let mut legacy_ver_end = legacy_db_end;
  legacy_ver_end[10..18].copy_from_slice(&1_u64.to_be_bytes());
  legacy_ver_end.push(VALKEY_VERSION_TAG);
  legacy_ver_end.extend_from_slice(&(biject64(1) + 1).to_be_bytes());
  let (p_lvs, p_lve) = physical_range(&codec, &legacy_ver_start, &legacy_ver_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_lvs, &p_lve, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );

  // Reject metadata prefix range and invalid space.
  let (p_ms, p_me) = physical_range(
    &codec,
    &valkey_meta_prefix(oid, 0, 0, 1),
    &valkey_meta_end(oid, 0, 0, 1),
  );
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_ms, &p_me, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );
  let (bad_db_s, bad_db_e) = valkey_db_bounds(oid, 0, 2, 1);
  let (p_bds, p_bde) = physical_range(&codec, &bad_db_s, &bad_db_e);
  assert!(
    codec
      .validate_unsafe_destroy_range(&p_bds, &p_bde, MIN_PHYSICAL_TABLE_ID)
      .is_err()
  );
}
