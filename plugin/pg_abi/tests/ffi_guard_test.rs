//! Verifies the uniform C ABI panic barrier and the Rust `AbiScope` mirror.

pub mod fixture_path;

use std::panic::panic_any;

use anydb_pg_abi::{
  AbiScope, CFuncSpec, PgAbiHost,
  ffi::{ffi_guard, ffi_guard_with},
};
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::PluginVolatility;
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant id")
}

fn did(raw: u64) -> DatabaseId {
  DatabaseId::new(raw)
}

#[test]
fn guard_returns_inner_value() {
  assert_eq!(ffi_guard(-1, || 42), 42);
}

#[test]
fn guard_replaces_panic_with_fallback() {
  let value = ffi_guard(0_u64, || {
    panic_any("extension trap");
  });
  assert_eq!(value, 0);
}

#[test]
fn guard_with_reports_panic_without_a_value() {
  let mut caught = false;
  let out = ffi_guard_with(
    || caught = true,
    || -> u32 {
      panic_any("extension trap");
    },
  );
  assert!(caught);
  assert_eq!(out, None);
}

#[test]
fn abi_scope_mirrors_and_restores_nested_scopes() {
  assert_eq!(AbiScope::current(), None);
  let outer = AbiScope::new(tid(7), did(3));
  let outer_guard = outer.enter();
  assert_eq!(AbiScope::current(), Some(outer));
  {
    let inner = AbiScope::new(tid(8), did(4));
    let _inner_guard = inner.enter();
    assert_eq!(AbiScope::current(), Some(inner));
  }
  assert_eq!(AbiScope::current(), Some(outer));
  drop(outer_guard);
  assert_eq!(AbiScope::current(), None);
}

#[test]
fn alloc_overflow_longjmp_releases_arena_and_keeps_palloc_working() {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let so_path_str = so_path.to_str().expect("fixture path is UTF-8");
  let scope = AbiScope::new(tid(1), did(1));
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let mut registry = PluginRegistry::new();

  let overflow = abi
    .load_c_func(
      CFuncSpec {
        sql_name: "c_alloc_overflow",
        mod_spec: so_path_str,
        link_symbol: "alloc_overflow",
        arg_ty_li: Vec::new(),
        ret_ty: SqlType::Void,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope,
      },
      &mut registry,
    )
    .expect("load alloc_overflow fixture");
  let add = abi
    .load_c_func(
      CFuncSpec {
        sql_name: "c_add_mul",
        mod_spec: so_path_str,
        link_symbol: "add_mul",
        arg_ty_li: vec![SqlType::Int4, SqlType::Int4],
        ret_ty: SqlType::Int4,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope,
      },
      &mut registry,
    )
    .expect("load add_mul fixture");

  let mut host = LocalPluginCallCtx::default();
  let error = overflow
    .invoke_scalar(&borrow_args(&[]), &mut host)
    .expect_err("oversized palloc must raise");
  assert_eq!(err_sqlstate(&error), "54000");

  // `CallArenaGuard::drop` already ran; a leaked `RefMut` would have panicked with
  // `BorrowMutError` here instead of performing the next allocation.
  assert_eq!(
    add
      .invoke_scalar(
        &borrow_args(&[OwnedDatum::Int4(1), OwnedDatum::Int4(2)]),
        &mut host
      )
      .expect("subsequent allocation must work"),
    OwnedDatum::Int4(30)
  );
}
