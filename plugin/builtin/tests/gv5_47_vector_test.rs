//! Regression test for `GV5_47` `subvector` `i32` boundary clipping.

use anydb_plugin::PgVectorPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{Datum, OwnedDatum};

fn registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgVectorPlugin);
  registry
    .install_builtin("vector", None, None, false, false)
    .expect("install vector");
  registry
}

fn eval(registry: &PluginRegistry, name: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
  let mut host = LocalPluginCallCtx::default();
  let arg_ref_li: Vec<Datum<'_>> = arg_li.iter().map(OwnedDatum::as_datum).collect();
  registry
    .resolve_func(name, arg_ref_li.len())
    .expect("registered function")
    .invoke_scalar(&arg_ref_li, &mut host)
}

fn vec(value: &[f32]) -> OwnedDatum {
  OwnedDatum::Vector(value.to_vec().into_boxed_slice())
}

fn as_vec(result: PluginResult<OwnedDatum>) -> Vec<f32> {
  match result.expect("evaluate function") {
    OwnedDatum::Vector(value) => value.into_vec(),
    other => panic!("expected vector, got {other:?}"),
  }
}

#[test]
fn subvector_clips_extreme_i32_bounds_without_overflow() {
  let registry = registry();

  for (start, count) in [(i32::MIN, 1), (i32::MIN + 1, 1), (i32::MAX, i32::MAX)] {
    let err = eval(
      &registry,
      "subvector",
      &[
        vec(&[1.0, 2.0, 3.0]),
        OwnedDatum::Int4(start),
        OwnedDatum::Int4(count),
      ],
    )
    .expect_err("empty clipped subvector must fail cleanly");
    assert_eq!(err_sqlstate(&err), "22000");
  }

  let clipped = as_vec(eval(
    &registry,
    "subvector",
    &[
      vec(&[1.0, 2.0, 3.0]),
      OwnedDatum::Int4(2),
      OwnedDatum::Int4(i32::MAX),
    ],
  ));
  assert_eq!(clipped, vec![2.0, 3.0]);

  let from_zero = as_vec(eval(
    &registry,
    "subvector",
    &[
      vec(&[1.0, 2.0, 3.0]),
      OwnedDatum::Int4(0),
      OwnedDatum::Int4(3),
    ],
  ));
  assert_eq!(from_zero, vec![1.0, 2.0]);
}
