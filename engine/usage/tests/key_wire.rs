//! Fixed big-endian tails of engine, tenant and flush sequence keys.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId};
use anydb_tuple::PREFIX_LEN;
use anydb_usage::{
  UsageKey, UsageTarget, decode_engine_key, decode_tenant_key, engine_hourly_key, flush_seq_key,
  tenant_hourly_key,
};

fn join(part_li: &[&[u8]]) -> Vec<u8> {
  part_li.concat()
}

fn key() -> UsageKey {
  UsageKey::new(
    EngineKind::Pg,
    3,
    TenantId::new(1),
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
fn tenant_row_tail_matches_the_big_endian_layout() {
  let raw = tenant_hourly_key(1, 7, 3);
  let want = join(&[
    &1_u64.to_be_bytes(),
    &7_u64.to_be_bytes(),
    &3_u64.to_be_bytes(),
  ]);
  assert_eq!(&raw[PREFIX_LEN..], want.as_slice());
  assert_eq!(
    decode_tenant_key(&raw).map(|part| (part.tenant_id, part.bucket, part.node_id)),
    Some((1, 7, 3))
  );
}

#[test]
fn flush_sequence_tail_matches_the_big_endian_layout() {
  let raw = flush_seq_key(UsageTarget::Sys, 3);
  let shard = anydb_usage::flush_shard(UsageTarget::Sys, 3);
  let want = join(&[&[shard, 0], &3_u64.to_be_bytes()]);
  assert_eq!(&raw[PREFIX_LEN..], want.as_slice());

  let raw = flush_seq_key(UsageTarget::Engine(EngineKind::Valkey), 5);
  let shard = anydb_usage::flush_shard(UsageTarget::Engine(EngineKind::Valkey), 5);
  let want = join(&[&[shard, EngineKind::Valkey as u8 + 1], &5_u64.to_be_bytes()]);
  assert_eq!(&raw[PREFIX_LEN..], want.as_slice());
}
