//! Key builders stay inside the inline stack buffer and round-trip.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId};
use anydb_usage::{
  UsageKey, UsageTarget, decode_engine_key, decode_tenant_key, engine_hourly_key, flush_seq_key,
  tenant_hourly_key,
};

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
fn prefix_with_never_spills_the_inline_key_buffer() {
  let key = key();
  let engine = engine_hourly_key(&key, 7);
  assert!(!engine.spilled(), "engine key escaped the inline buffer");
  assert_eq!(decode_engine_key(&engine).map(|(_, key, _)| key), Some(key));

  let tenant = tenant_hourly_key(1, 7, 3);
  assert!(!tenant.spilled(), "tenant key escaped the inline buffer");
  let part = decode_tenant_key(&tenant).expect("tenant key");
  assert_eq!((part.tenant_id, part.bucket, part.node_id), (1, 7, 3));

  let seq = flush_seq_key(UsageTarget::Sys, 3, 9);
  assert!(!seq.spilled(), "flush key escaped the inline buffer");
}
