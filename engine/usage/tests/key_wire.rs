//! Fixed big-endian tails of engine and org keys.

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId};
use anydb_tuple::PREFIX_LEN;
use anydb_usage::{
  UsageKey, decode_engine_key, decode_org_key, engine_hourly_key, org_hourly_key,
};

fn join(part_li: &[&[u8]]) -> Vec<u8> {
  part_li.concat()
}

fn key() -> UsageKey {
  UsageKey::new(
    EngineKind::Pg,
    3,
    OrgId::new(1),
    DatabaseId::new(2),
    RoleId::new(4),
  )
}

#[test]
fn engine_row_tail_matches_the_big_endian_layout() {
  let key = key();
  let raw = engine_hourly_key(&key, 7);
  let want = join(&[
    &1_u64.to_be_bytes(),
    &7_u64.to_be_bytes(),
    &[EngineKind::Pg as u8],
    &2_u64.to_be_bytes(),
    &4_u64.to_be_bytes(),
    &3_u64.to_be_bytes(),
  ]);
  assert_eq!(&raw[PREFIX_LEN..], want.as_slice());
  assert_eq!(
    decode_engine_key(&raw).map(|(_, key, bucket)| (key, bucket)),
    Some((key, 7))
  );
}

#[test]
fn org_row_tail_matches_the_big_endian_layout() {
  let raw = org_hourly_key(1, 7, 3);
  let want = join(&[
    &1_u64.to_be_bytes(),
    &7_u64.to_be_bytes(),
    &3_u64.to_be_bytes(),
  ]);
  assert_eq!(&raw[PREFIX_LEN..], want.as_slice());
  assert_eq!(
    decode_org_key(&raw).map(|part| (part.org_id, part.bucket, part.node_id)),
    Some((1, 7, 3))
  );
}
