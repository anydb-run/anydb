#![cfg(feature = "pgext")]
//! Regression tests for `GV2_32`: `hash16_hash_extended` / `hash32_hash_extended`
//! seeded hashing and accurate non-`bigint` seed error reporting.

use anydb_plugin::PgextPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::OwnedDatum;
use ihash::seed::hash64 as hash64_seeded;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgextPlugin::new());
  registry
    .install_builtin("anydb_pgext", None, None, false, false)
    .expect("install anydb_pgext");
  registry
}

fn eval(registry: &PluginRegistry, name: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
  let mut ctx = LocalPluginCallCtx::default();
  registry
    .resolve_func(name, arg_li.len())
    .unwrap_or_else(|| panic!("missing function {name}"))
    .invoke_scalar(&borrow_args(arg_li), &mut ctx)
}

#[test]
fn hash_extended_uses_seeded_hash_and_rejects_non_bigint_seed() {
  let reg = registry();
  let h16_bytes = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
  ];
  let h32_bytes = [0x42_u8; 32];

  let h16 = eval(
    &reg,
    "bytea_to_hash16",
    &[OwnedDatum::Bytea(h16_bytes.into())],
  )
  .unwrap();
  let h32 = eval(
    &reg,
    "bytea_to_hash32",
    &[OwnedDatum::Bytea(h32_bytes.into())],
  )
  .unwrap();

  for &(fn_name, datum, raw) in &[
    ("hash16_hash_extended", &h16, h16_bytes.as_slice()),
    ("hash32_hash_extended", &h32, h32_bytes.as_slice()),
  ] {
    let s0 = eval(&reg, fn_name, &[datum.clone(), OwnedDatum::Int8(0)]).unwrap();
    let s1 = eval(&reg, fn_name, &[datum.clone(), OwnedDatum::Int8(1)]).unwrap();
    let s_neg = eval(&reg, fn_name, &[datum.clone(), OwnedDatum::Int8(-7)]).unwrap();
    let s_mix = eval(
      &reg,
      fn_name,
      &[
        datum.clone(),
        OwnedDatum::Int8(0x1234_5678_9abc_def0_u64 as i64),
      ],
    )
    .unwrap();

    assert_eq!(s0, OwnedDatum::Int8(hash64_seeded(raw, 0) as i64));
    assert_eq!(s1, OwnedDatum::Int8(hash64_seeded(raw, 1) as i64));
    assert_eq!(
      s_neg,
      OwnedDatum::Int8(hash64_seeded(raw, (-7_i64) as u64) as i64)
    );
    assert_eq!(
      s_mix,
      OwnedDatum::Int8(hash64_seeded(raw, 0x1234_5678_9abc_def0_u64) as i64)
    );

    let (OwnedDatum::Int8(v0), OwnedDatum::Int8(v1)) = (&s0, &s1) else {
      panic!("expected bigint result from {fn_name}");
    };
    assert_ne!(
      (*v0 as u64) ^ (*v1 as u64),
      1,
      "{fn_name} must avalanche seed instead of XORing"
    );

    for bad_seed in [OwnedDatum::Int4(1), OwnedDatum::Text("1".into())] {
      let err =
        eval(&reg, fn_name, &[datum.clone(), bad_seed]).expect_err("non-bigint seed must fail");
      assert_eq!(err_sqlstate(&err), "42804");
      let msg = err.to_string();
      assert!(
        msg.contains("expected bigint seed argument"),
        "unexpected error message: {msg}"
      );
    }
  }
}
