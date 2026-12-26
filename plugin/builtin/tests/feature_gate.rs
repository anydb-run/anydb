//! Verifies every Cargo plugin feature selects exactly its built-in provider.

use anydb_plugin::builtin_plugin_set;
#[cfg(not(feature = "builtin_all"))]
use anydb_plugin_core::PluginRegistry;
#[cfg(feature = "builtin_all")]
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
#[cfg(feature = "builtin_all")]
use anydb_spi_plugin::{PgPlugin, PluginScalarDispatch};
#[cfg(feature = "builtin_all")]
use anydb_spi_type::{Datum, SqlType};

/// Canonical names checked against the compiled feature set.
const ALL_PLUGIN_LI: [&str; 9] = [
  "pg_trgm",
  "pgcrypto",
  "uuid-ossp",
  "citext",
  "unaccent",
  "fuzzystrmatch",
  "vector",
  "hstore",
  "anydb_pgext",
];

/// Built-in names enabled by the current Cargo feature set.
const ENABLED_PLUGIN_LI: &[&str] = &[
  #[cfg(feature = "pg_trgm")]
  "pg_trgm",
  #[cfg(feature = "pgcrypto")]
  "pgcrypto",
  #[cfg(feature = "uuid_ossp")]
  "uuid-ossp",
  #[cfg(feature = "citext")]
  "citext",
  #[cfg(feature = "unaccent")]
  "unaccent",
  #[cfg(feature = "fuzzystrmatch")]
  "fuzzystrmatch",
  #[cfg(feature = "pgvector")]
  "vector",
  #[cfg(feature = "hstore")]
  "hstore",
  #[cfg(feature = "pgext")]
  "anydb_pgext",
];

#[test]
fn feature_gate_selects_exact_builtin_plugin_set() {
  let mut reg = PluginRegistry::new();
  builtin_plugin_set()
    .populate(&mut reg)
    .expect("built-in plugins populate");

  for name in ALL_PLUGIN_LI {
    assert_eq!(
      reg.has_builtin(name),
      ENABLED_PLUGIN_LI.contains(&name),
      "built-in feature mismatch for {name}"
    );
  }
  assert_eq!(reg.available_li().len(), ENABLED_PLUGIN_LI.len());
}

#[test]
fn native_abi_follows_pg_abi_feature() {
  assert_eq!(
    builtin_plugin_set().native_abi_enabled(),
    cfg!(feature = "pg_abi")
  );
}

#[cfg(feature = "builtin_all")]
#[test]
fn scalar_dispatch_and_case_insensitive_invoke_scalar_agree() {
  use anydb_plugin::{
    CitextPlugin, FuzzyStrMatchPlugin, HstorePlugin, PgCryptoPlugin, PgTrgmPlugin, PgVectorPlugin,
    PgextPlugin, UnaccentPlugin, UuidOsspPlugin,
  };
  use anydb_spi_plugin::PluginVolatility;

  fn sample_arg(ty: SqlType) -> Datum<'static> {
    match ty {
      SqlType::Int2 => Datum::Int2(1),
      SqlType::Int4 => Datum::Int4(1),
      SqlType::Int8 => Datum::Int8(1),
      SqlType::Float4 => Datum::Float4(0.3),
      SqlType::Float8 => Datum::Float8(0.3),
      SqlType::Bool => Datum::Bool(true),
      SqlType::Bytea => Datum::Bytea(b"ab"),
      SqlType::Vector => Datum::Vector(&[1.0_f32, 0.0]),
      _ => Datum::Text("ab"),
    }
  }

  fn check_plugin<P: PgPlugin>(plugin: &P) {
    let mut host = LocalPluginCallCtx::default();
    for (idx, def) in plugin.func_li().iter().enumerate() {
      if def.returns_set {
        assert!(
          plugin.scalar_dispatch(idx).is_none(),
          "{} SRF should not expose scalar_dispatch",
          def.name
        );
        continue;
      }
      let dispatch = plugin
        .scalar_dispatch(idx)
        .unwrap_or_else(|| panic!("missing scalar_dispatch for {}", def.name));
      let args: Vec<Datum<'_>> = def.arg_ty_li.iter().map(|&ty| sample_arg(ty)).collect();
      let via_ptr = match dispatch {
        PluginScalarDispatch::Ptr(ptr) => ptr(&args, &mut host),
        PluginScalarDispatch::Tagged(ptr, tag) => ptr(tag, &args, &mut host),
      };
      let upper_name = def.name.to_ascii_uppercase();
      let via_name = plugin.invoke_scalar(&upper_name, &args, &mut host);
      match (via_ptr, via_name) {
        (Ok(a), Ok(b)) => {
          // Non-deterministic functions (UUID/CSPRNG) still return the declared type.
          if def.volatility == PluginVolatility::Volatile {
            assert_eq!(a.sql_type(), b.sql_type(), "{}", def.name);
          } else {
            assert_eq!(a, b, "{}", def.name);
          }
        }
        (Err(ea), Err(eb)) => {
          assert_eq!(err_sqlstate(&ea), err_sqlstate(&eb), "{}", def.name);
        }
        (left, right) => panic!(
          "dispatch mismatch for {}: ptr={left:?}, name={right:?}",
          def.name
        ),
      }
    }
  }

  let pgext = PgextPlugin::new();
  check_plugin(&PgTrgmPlugin);
  check_plugin(&PgCryptoPlugin);
  check_plugin(&UuidOsspPlugin);
  check_plugin(&CitextPlugin);
  check_plugin(&UnaccentPlugin);
  check_plugin(&FuzzyStrMatchPlugin);
  check_plugin(&PgVectorPlugin);
  check_plugin(&HstorePlugin);
  check_plugin(&pgext);
}
