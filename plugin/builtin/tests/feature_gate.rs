//! Verifies every Cargo plugin feature selects exactly its built-in provider.

use anydb_plugin::builtin_plugin_set;
#[cfg(not(feature = "builtin_all"))]
use anydb_plugin_core::PluginRegistry;
#[cfg(feature = "builtin_all")]
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry};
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
fn scalar_dispatch_is_complete_and_index_aligned() {
  use anydb_plugin::{
    CitextPlugin, FuzzyStrMatchPlugin, HstorePlugin, PgCryptoPlugin, PgTrgmPlugin, PgVectorPlugin,
    PgextPlugin, UnaccentPlugin, UuidOsspPlugin,
  };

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

  /// Every scalar must dispatch through a static pointer; set-returning
  /// functions own the tail of the list and stream through `invoke_set`.
  fn check_plugin<P: PgPlugin>(plugin: &P) {
    let mut host = LocalPluginCallCtx::default();
    for (idx, def) in plugin.func_li().iter().enumerate() {
      let dispatch = plugin.scalar_dispatch(idx);
      if def.returns_set {
        assert!(
          dispatch.is_none(),
          "{}::{} is a set-returning function",
          plugin.manifest().name,
          def.name
        );
        continue;
      }
      let Some(dispatch) = dispatch else {
        panic!(
          "{}::{} has no scalar dispatch",
          plugin.manifest().name,
          def.name
        );
      };
      let args: Vec<Datum<'_>> = def.arg_ty_li.iter().map(|&ty| sample_arg(ty)).collect();
      let result = match dispatch {
        PluginScalarDispatch::Ptr(ptr) => ptr(&args),
        PluginScalarDispatch::Tagged(ptr, tag) => ptr(tag, &args),
        PluginScalarDispatch::Host(ptr) => ptr(&args, &mut host),
        PluginScalarDispatch::Compute(ptr) => ptr(&args, &mut host),
      };
      if let Ok(value) = result {
        {
          let ty = value.sql_type();
          // Array values report their element-independent family, a declared
          // `bit` is carried as `varbit`, and logical text types (`citext`,
          // `hstore`, `json`) are carried as `text`.
          let array_ok =
            ty.is_some_and(|ty| ty.is_array() || ty == SqlType::AnyArray) && def.ret_ty.is_array();
          let bit_ok = def.ret_ty == SqlType::Bit && ty == Some(SqlType::VarBit);
          let text_carrier_ok = matches!(
            def.ret_ty,
            SqlType::Citext | SqlType::Hstore | SqlType::Json
          ) && ty == Some(SqlType::Text);
          assert!(
            ty == Some(def.ret_ty)
              || array_ok
              || bit_ok
              || text_carrier_ok
              || def.ret_ty == SqlType::Record,
            "{}::{} returned {ty:?}, declared {:?}",
            plugin.manifest().name,
            def.name,
            def.ret_ty
          );
        }
      }
      // The by-name entry point no longer resolves anything.
      let by_name = plugin.invoke_scalar(def.name.as_ref(), &args, &mut host);
      assert!(
        matches!(by_name, Err(anydb_spi_plugin::PluginErr::NotFound(_))),
        "{}::{} must not resolve by name",
        plugin.manifest().name,
        def.name
      );
    }
    assert!(
      plugin.scalar_dispatch(plugin.func_li().len()).is_none(),
      "out-of-range index must not dispatch"
    );
  }

  check_plugin(&PgTrgmPlugin);
  check_plugin(&PgCryptoPlugin);
  check_plugin(&UuidOsspPlugin);
  check_plugin(&CitextPlugin);
  check_plugin(&UnaccentPlugin);
  check_plugin(&FuzzyStrMatchPlugin);
  check_plugin(&PgVectorPlugin);
  check_plugin(&HstorePlugin);
  check_plugin(&PgextPlugin::new());
}
