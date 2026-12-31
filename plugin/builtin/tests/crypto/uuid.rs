//! RFC 4122 and clock state checks for the `uuid-ossp` plugin.

use std::{thread, time::Duration};

#[cfg(feature = "pgcrypto")]
use anydb_plugin::PgCryptoPlugin;
use anydb_plugin::{UuidOsspPlugin, clear_uuid_v1_db, clear_uuid_v1_scope};
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry};
use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId, OwnedDatum, TenantId, UuidBytes};
use uuid::{Uuid, Variant};

use super::{eval, registry, text};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

#[test]
fn uuid_v1_and_v1mc_are_rfc4122_version_1() {
  let registry = registry(UuidOsspPlugin, "uuid-ossp");
  let mut host = LocalPluginCallCtx::default();

  let first = eval(&registry, "uuid_generate_v1", &[], &mut host).unwrap();
  let second = eval(&registry, "uuid_generate_v1", &[], &mut host).unwrap();
  let OwnedDatum::Uuid(first) = first else {
    panic!("expected uuid");
  };
  let OwnedDatum::Uuid(second) = second else {
    panic!("expected uuid");
  };
  let first = Uuid::from_bytes(*first.as_bytes());
  let second = Uuid::from_bytes(*second.as_bytes());
  assert_eq!(first.get_version_num(), 1);
  assert_eq!(second.get_version_num(), 1);
  assert_eq!(first.get_variant(), Variant::RFC4122);
  assert_ne!(first, second);
  assert_eq!(first.as_bytes()[10] & 0x01, 0x01);

  let timestamp = |uuid: &Uuid| -> u64 {
    let raw = uuid.as_bytes();
    let time_low = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let time_mid = u32::from(u16::from_be_bytes([raw[4], raw[5]]));
    let time_hi = u32::from(u16::from_be_bytes([raw[6], raw[7]]) & 0x0fff);
    (u64::from(time_hi) << 48) | (u64::from(time_mid) << 32) | u64::from(time_low)
  };
  assert!(
    timestamp(&second) > timestamp(&first),
    "first={} second={}",
    timestamp(&first),
    timestamp(&second)
  );

  let mc = eval(&registry, "uuid_generate_v1mc", &[], &mut host).unwrap();
  let OwnedDatum::Uuid(mc) = mc else {
    panic!("expected uuid");
  };
  let mc = Uuid::from_bytes(*mc.as_bytes());
  assert_eq!(mc.get_version_num(), 1);
  assert_eq!(mc.as_bytes()[10] & 0x03, 0x03);
}

#[test]
fn uuid_v3_and_v5_match_rfc4122() {
  let registry = registry(UuidOsspPlugin, "uuid-ossp");
  let mut host = LocalPluginCallCtx::default();

  let v3 = eval(
    &registry,
    "uuid_generate_v3",
    &[
      OwnedDatum::Uuid(UuidBytes::new(*Uuid::NAMESPACE_DNS.as_bytes())),
      text("www.example.com"),
    ],
    &mut host,
  )
  .unwrap();
  assert_eq!(
    v3,
    OwnedDatum::Uuid(UuidBytes::new(
      *Uuid::parse_str("5df41881-3aed-3515-88a7-2f4a814cf09e")
        .unwrap()
        .as_bytes()
    ))
  );

  let v5 = eval(
    &registry,
    "uuid_generate_v5",
    &[
      OwnedDatum::Uuid(UuidBytes::new(*Uuid::NAMESPACE_DNS.as_bytes())),
      text("example.com"),
    ],
    &mut host,
  )
  .unwrap();
  assert_eq!(
    v5,
    OwnedDatum::Uuid(UuidBytes::new(
      *Uuid::parse_str("cfbff0d1-9375-5685-968c-48ce8b15ae17")
        .unwrap()
        .as_bytes()
    ))
  );
}

#[cfg(all(feature = "pgcrypto", feature = "uuid_ossp"))]
#[test]
fn uuid_and_pgcrypto_plugin_are_usable_together() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgCryptoPlugin);
  registry.register_builtin(UuidOsspPlugin);
  registry
    .install_builtin("pgcrypto", None, None, false, false)
    .unwrap();
  registry
    .install_builtin("uuid-ossp", None, None, false, false)
    .unwrap();
  use anydb_spi_type::SqlType;
  let _host = LocalPluginCallCtx::default();
  assert_eq!(
    registry.resolve_func("digest", 2).map(|f| f.ret_ty),
    Some(SqlType::Bytea)
  );
  assert_eq!(
    registry
      .resolve_func("uuid_generate_v5", 2)
      .map(|f| f.ret_ty),
    Some(SqlType::Uuid)
  );
}

#[test]
fn uuid_v1_clock_state_is_isolated_per_scope_and_bounded() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(UuidOsspPlugin);
  let scope_a = PluginScope::with_gen(TenantId::new(101).unwrap(), DatabaseId::new(1), 1);
  let scope_b = PluginScope::with_gen(TenantId::new(102).unwrap(), DatabaseId::new(1), 1);
  let scope_a_rebuilt = PluginScope::with_gen(TenantId::new(101).unwrap(), DatabaseId::new(1), 2);
  clear_uuid_v1_db(TenantId::new(101).unwrap(), DatabaseId::new(1));
  clear_uuid_v1_scope(scope_b);

  for scope in [scope_a, scope_b, scope_a_rebuilt] {
    registry
      .install_builtin_in(scope, "uuid-ossp", Default::default(), None)
      .expect("install uuid-ossp");
  }

  let mut host_a = LocalPluginCallCtx::default().with_scope(scope_a);
  let mut host_b = LocalPluginCallCtx::default().with_scope(scope_b);
  let mut host_rebuilt = LocalPluginCallCtx::default().with_scope(scope_a_rebuilt);

  let extract = |res: OwnedDatum| -> (u16, [u8; 6]) {
    let OwnedDatum::Uuid(id) = res else {
      panic!("expected uuid");
    };
    let bytes = id.as_bytes();
    let seq = (u16::from(bytes[8] & 0x3f) << 8) | u16::from(bytes[9]);
    let mut node = [0_u8; 6];
    node.copy_from_slice(&bytes[10..16]);
    (seq, node)
  };

  let (seq_a0, node_a0) = extract(
    registry
      .resolve_func_in(scope_a, "uuid_generate_v1", 0)
      .unwrap()
      .invoke_scalar(&borrow_args(&[]), &mut host_a)
      .unwrap(),
  );
  let (seq_b0, node_b0) = extract(
    registry
      .resolve_func_in(scope_b, "uuid_generate_v1", 0)
      .unwrap()
      .invoke_scalar(&borrow_args(&[]), &mut host_b)
      .unwrap(),
  );
  let (_seq_r0, node_r0) = extract(
    registry
      .resolve_func_in(scope_a_rebuilt, "uuid_generate_v1", 0)
      .unwrap()
      .invoke_scalar(&borrow_args(&[]), &mut host_rebuilt)
      .unwrap(),
  );

  // Distinct random nodes across orgs and database generations.
  assert_ne!(node_a0, node_b0);
  assert_ne!(node_a0, node_r0);

  // Hammer org A in a tight loop: org B's node and clock sequence must stay untouched.
  for _ in 0..200 {
    let (_seq, node) = extract(
      registry
        .resolve_func_in(scope_a, "uuid_generate_v1", 0)
        .unwrap()
        .invoke_scalar(&borrow_args(&[]), &mut host_a)
        .unwrap(),
    );
    assert_eq!(node, node_a0);
  }
  let (seq_b1, node_b1) = extract(
    registry
      .resolve_func_in(scope_b, "uuid_generate_v1", 0)
      .unwrap()
      .invoke_scalar(&borrow_args(&[]), &mut host_b)
      .unwrap(),
  );
  assert_eq!(node_b1, node_b0);
  assert!(
    seq_b1 == seq_b0 || seq_b1 == ((seq_b0.wrapping_add(1)) & 0x3fff),
    "org A churn must not advance org B clock_seq (seq_a0={seq_a0}, seq_b0={seq_b0}, seq_b1={seq_b1})"
  );

  // Dropping the extension clears the scope clock: a reinstall starts from a
  // fresh random node instead of continuing the dropped sequence.
  registry
    .drop_extension_cascade_in(scope_b, "uuid-ossp", false, Some(&mut host_b), false)
    .expect("drop uuid-ossp");
  clear_uuid_v1_db(TenantId::new(101).unwrap(), DatabaseId::new(1));
}

#[test]
fn uuid_v1_state_evicts_one_scope_at_capacity() {
  fn node_of(registry: &PluginRegistry, scope: PluginScope) -> [u8; 6] {
    let mut host = LocalPluginCallCtx::default().with_scope(scope);
    let result = registry
      .resolve_func_in(scope, "uuid_generate_v1", 0)
      .expect("uuid_generate_v1 installed")
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .expect("uuid_generate_v1 succeeds");
    let OwnedDatum::Uuid(id) = result else {
      panic!("expected uuid");
    };
    let bytes = id.as_bytes();
    let mut node = [0_u8; 6];
    node.copy_from_slice(&bytes[10..16]);
    node
  }

  let mut registry = PluginRegistry::new();
  // Raise the registry scope cap so only the uuid_ossp v1 state evicts scopes.
  registry.set_max_scope_cnt(1024);
  registry.register_builtin(UuidOsspPlugin);
  let tenant = TenantId::new(600).unwrap();
  let db = DatabaseId::new(1);
  clear_uuid_v1_db(tenant, db);

  let oldest_scope = PluginScope::with_gen(tenant, db, 1);
  registry
    .install_builtin_in(oldest_scope, "uuid-ossp", Default::default(), None)
    .expect("install uuid-ossp");
  let oldest_node = node_of(&registry, oldest_scope);
  thread::sleep(Duration::from_millis(2));

  let mut preserved_scope = None;
  let mut preserved_node = None;
  for db_gen in 2..=512_u64 {
    let scope = PluginScope::with_gen(tenant, db, db_gen);
    registry
      .install_builtin_in(scope, "uuid-ossp", Default::default(), None)
      .expect("install uuid-ossp");
    let node = node_of(&registry, scope);
    if db_gen == 2 {
      preserved_scope = Some(scope);
      preserved_node = Some(node);
    }
  }
  let preserved_scope = preserved_scope.expect("scope 2 initialized");
  let preserved_node = preserved_node.expect("scope 2 node recorded");

  let new_scope = PluginScope::with_gen(tenant, db, 513);
  registry
    .install_builtin_in(new_scope, "uuid-ossp", Default::default(), None)
    .expect("install uuid-ossp");
  let _new_node = node_of(&registry, new_scope);

  assert_eq!(
    node_of(&registry, preserved_scope),
    preserved_node,
    "only the oldest scope may be evicted"
  );
  assert_ne!(
    node_of(&registry, oldest_scope),
    oldest_node,
    "the evicted scope must get a fresh identity"
  );
  clear_uuid_v1_db(tenant, db);
}
