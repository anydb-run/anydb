//! Targeted tests for `GV1_40` built-in bounds (`vector` early dimension cutoff and
//! bounded LRU `uuid-ossp` scope eviction).

#[cfg(feature = "pgvector")]
use std::fmt::Write as _;

#[cfg(feature = "pgvector")]
use anydb_plugin::PgVectorPlugin;
#[cfg(feature = "uuid_ossp")]
use anydb_plugin::{UuidOsspPlugin, clear_uuid_v1_db};
#[cfg(feature = "pgvector")]
use anydb_plugin_core::SQLSTATE_PROGRAM_LIMIT_EXCEEDED;
#[cfg(any(feature = "pgvector", feature = "uuid_ossp"))]
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
#[cfg(feature = "uuid_ossp")]
use anydb_spi_plugin::PluginScope;
#[cfg(any(feature = "pgvector", feature = "uuid_ossp"))]
use anydb_spi_type::OwnedDatum;
#[cfg(feature = "uuid_ossp")]
use anydb_spi_type::{DatabaseId, TenantId, UuidBytes};
#[cfg(feature = "uuid_ossp")]
use uuid::Uuid;

#[cfg(any(feature = "pgvector", feature = "uuid_ossp"))]
fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

#[cfg(feature = "pgvector")]
#[test]
fn gv1_40_parse_vec_text_rejects_oversized_before_tail_parse() {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(PgVectorPlugin);
  reg
    .install_builtin("vector", None, None, false, false)
    .expect("install vector");

  let mut raw = String::with_capacity(16_010 * 3);
  raw.push('[');
  for i in 0..16_000 {
    if i > 0 {
      raw.push(',');
    }
    raw.push('1');
  }
  // If `parse_vec_text` scanned past MAX_DIM (16000) before stopping, "bad" at index 16000
  // would trigger SQLSTATE 22P02 instead of 54000 (`SQLSTATE_PROGRAM_LIMIT_EXCEEDED`).
  let _ = write!(raw, ",bad]");

  let mut host = LocalPluginCallCtx::default();
  let err = reg
    .resolve_func("vector_in", 1)
    .expect("vector_in registered")
    .invoke_scalar(&borrow_args(&[OwnedDatum::Text(raw.into())]), &mut host)
    .expect_err("oversized vector rejected");
  assert_eq!(err_sqlstate(&err), SQLSTATE_PROGRAM_LIMIT_EXCEEDED);
}

#[cfg(feature = "uuid_ossp")]
#[test]
fn gv1_40_uuid_v1_keeps_distinct_clocks_per_scope() {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(UuidOsspPlugin);
  reg
    .install_builtin("uuid-ossp", None, None, false, false)
    .expect("install uuid-ossp");

  let v1_fn = reg
    .resolve_func("uuid_generate_v1", 0)
    .expect("uuid_generate_v1 registered");

  let mut prev = None;
  for idx in 1_u64..=64 {
    let sc = PluginScope::with_gen(
      TenantId::new(300 + idx).expect("t"),
      DatabaseId::new(1),
      idx,
    );
    let mut host = LocalPluginCallCtx::default().with_scope(sc);
    let OwnedDatum::Uuid(UuidBytes(raw)) = v1_fn
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .expect("v1")
    else {
      panic!("expected uuid");
    };
    let parsed = Uuid::from_bytes(raw);
    assert_eq!(parsed.get_version_num(), 1);
    assert_ne!(Some(raw), prev);
    prev = Some(raw);
  }

  // Re-touching scope 64 before introducing 7 more keeps scope 64 hot.
  let hot_sc = PluginScope::with_gen(TenantId::new(364).expect("t"), DatabaseId::new(1), 64);
  let mut hot_host = LocalPluginCallCtx::default().with_scope(hot_sc);
  assert!(matches!(
    v1_fn
      .invoke_scalar(&borrow_args(&[]), &mut hot_host)
      .expect("hot v1"),
    OwnedDatum::Uuid(_)
  ));
  for idx in 65_u64..=71 {
    let sc = PluginScope::with_gen(
      TenantId::new(300 + idx).expect("t"),
      DatabaseId::new(1),
      idx,
    );
    let mut host = LocalPluginCallCtx::default().with_scope(sc);
    assert!(matches!(
      v1_fn
        .invoke_scalar(&borrow_args(&[]), &mut host)
        .expect("v1"),
      OwnedDatum::Uuid(_)
    ));
  }

  for idx in 1_u64..=71 {
    clear_uuid_v1_db(TenantId::new(300 + idx).expect("t"), DatabaseId::new(1));
  }
}
