//! Verifies the uniform C ABI panic barrier and the Rust `AbiScope` mirror.

use std::panic::panic_any;

use anydb_base::{DatabaseId, TenantId};
use anydb_pg_abi::{
  AbiScope,
  ffi::{ffi_guard, ffi_guard_with},
};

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
  let outer = AbiScope::new(TenantId::new(7), DatabaseId::new(3));
  let outer_guard = outer.enter();
  assert_eq!(AbiScope::current(), Some(outer));
  {
    let inner = AbiScope::new(TenantId::new(8), DatabaseId::new(4));
    let _inner_guard = inner.enter();
    assert_eq!(AbiScope::current(), Some(inner));
  }
  assert_eq!(AbiScope::current(), Some(outer));
  drop(outer_guard);
  assert_eq!(AbiScope::current(), None);
}
