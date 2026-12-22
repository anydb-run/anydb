//! Zero-allocation extension lookup coverage for the inline name key.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
};

use anydb_base::{OwnedDatum, SqlType};
use anydb_engine_spi::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_plugin_spi::{ExtName, NameFold, PluginManifest, PluginRegistry, PluginSpec};

/// Counts heap allocations so the tests can prove the read path stays quiet.
struct CountingAlloc;

thread_local! {
  /// Per-thread allocation counter; libtest may run unrelated threads.
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

fn count_alloc() {
  // `try_with` keeps allocator re-entry during TLS teardown from panicking.
  let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
}

fn alloc_count() -> usize {
  ALLOC_CNT.with(Cell::get)
}

// SAFETY: Every method forwards to the system allocator unchanged.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    count_alloc();
    // SAFETY: Forwarded caller contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Forwarded caller contract.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    count_alloc();
    // SAFETY: Forwarded caller contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn sample_spec() -> PluginSpec {
  PluginSpec::new(PluginManifest::simple(
    "Demo_Ext",
    "1.0",
    "inline key sample",
  ))
  .with_func_li(vec![PluginFuncDef::scalar_fn(
    "demo_func",
    vec![SqlType::Int4],
    SqlType::Int4,
    |_arg_li, _host| Ok(OwnedDatum::Null),
  )])
  .with_op_li(vec![PluginOpDef::static_binary(
    "@@",
    None,
    SqlType::Int4,
    SqlType::Bool,
    "demo_func",
  )])
  .with_type_li(vec![PluginTypeDef::static_def(
    "demo_type",
    SqlType::Text,
    false,
    None,
    None,
  )])
}

#[test]
fn short_names_stay_inline_and_fold_to_canonical_form() {
  let key = ExtName::new("UUID_OSSP");
  assert!(key.is_inline());
  assert_eq!(key.as_str(), "uuid-ossp");
  assert_eq!(ExtName::lower("Demo_Type").as_str(), "demo_type");
  let long = ExtName::new("an-extension-name-longer-than-inline");
  assert!(!long.is_inline());
  assert_eq!(long.as_str(), "an-extension-name-longer-than-inline");
}

#[test]
fn plain_folding_skips_extension_aliases() {
  assert_eq!(NameFold::plain(" PGVECTOR ").as_str(), "pgvector");
  assert_eq!(NameFold::canonical(" PGVECTOR ").as_str(), "vector");
  assert_eq!(NameFold::canonical("PgVector").as_str(), "vector");
}

#[test]
fn lowercase_and_folded_lookups_never_allocate() {
  let mut reg = PluginRegistry::new();
  reg.register_spec(sample_spec());
  reg
    .install_builtin("demo_ext", None, None, false, false)
    .expect("install sample extension");
  // Warm every lookup once so lazy runtime initialization stays out of the
  // measured region.
  assert!(reg.is_installed("demo_ext"));
  assert!(reg.resolve_func("demo_func", 1).is_some());

  let before = alloc_count();
  assert!(reg.is_installed("demo_ext"));
  assert!(reg.is_installed("DEMO_EXT"));
  assert!(reg.is_installed("DeMo_eXt"));
  assert!(reg.has_builtin("DEMO_EXT"));
  assert!(reg.resolve_func("DEMO_FUNC", 1).is_some());
  assert!(reg.resolve_op("@@", None, SqlType::Int4).is_some());
  assert!(reg.resolve_type("DEMO_TYPE").is_some());
  let after = alloc_count();
  assert_eq!(
    after, before,
    "registry lookups must not allocate on lower-case or folded queries"
  );
}
