//! Integration tests for the built-in `vector` (`pgvector`) extension provider.

use std::slice::from_ref;

use anydb_plugin::PgVectorPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{OwnedDatum, SqlType};
use anydb_tuple::VectorFloat32Ref;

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
  registry
    .resolve_func(name, arg_li.len())
    .expect("registered function")
    .eval_scalar(arg_li, &mut host)
}

fn vec(value: &[f32]) -> OwnedDatum {
  OwnedDatum::Vector(value.to_vec().into_boxed_slice())
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn as_f64(result: PluginResult<OwnedDatum>) -> f64 {
  match result.expect("evaluate function") {
    OwnedDatum::Float8(value) => value,
    other => panic!("expected float8, got {other:?}"),
  }
}

fn as_vec(result: PluginResult<OwnedDatum>) -> Vec<f32> {
  match result.expect("evaluate function") {
    OwnedDatum::Vector(value) => value.into_vec(),
    other => panic!("expected vector, got {other:?}"),
  }
}

fn sqlstate(result: PluginResult<OwnedDatum>) -> &'static str {
  err_sqlstate(&result.expect_err("expected an error"))
}

#[test]
fn distance_kernel_and_dim() {
  let registry = registry();

  let distance = as_f64(eval(
    &registry,
    "l2_distance",
    &[vec(&[0.0, 0.0]), vec(&[3.0, 4.0])],
  ));
  assert_eq!(distance, 5.0);

  let dim = eval(&registry, "vector_dims", &[vec(&[1.0, 2.0, 3.0])]).expect("vector_dims");
  assert_eq!(dim, OwnedDatum::Int4(3));

  let norm = as_f64(eval(&registry, "vector_norm", &[vec(&[3.0, 4.0])]));
  assert_eq!(norm, 5.0);

  let cosine = as_f64(eval(
    &registry,
    "cosine_distance",
    &[vec(&[1.0, 0.0]), vec(&[1.0, 0.0])],
  ));
  assert_eq!(cosine, 0.0);

  let negative = as_f64(eval(
    &registry,
    "vector_negative_inner_product",
    &[vec(&[1.0, 2.0]), vec(&[3.0, 4.0])],
  ));
  assert_eq!(negative, -11.0);

  let l1 = as_f64(eval(
    &registry,
    "l1_distance",
    &[vec(&[1.0, 2.0]), vec(&[4.0, 6.0])],
  ));
  assert_eq!(l1, 7.0);
}

#[test]
fn distance_match_vector_float32_ref() {
  let registry = registry();
  let left = [1.0e20_f32, 0.0];
  let right = [0.0_f32, 1.0];
  let left_ref = VectorFloat32Ref::from_f32(&left).expect("valid vector");
  let right_ref = VectorFloat32Ref::from_f32(&right).expect("valid vector");

  let l2 = as_f64(eval(&registry, "l2_distance", &[vec(&left), vec(&right)]));
  assert_eq!(l2, left_ref.l2_distance(right_ref).expect("kernel"));

  let ip = as_f64(eval(&registry, "inner_product", &[vec(&left), vec(&right)]));
  assert_eq!(ip, left_ref.inner_product(right_ref).expect("kernel"));

  let l1 = as_f64(eval(&registry, "l1_distance", &[vec(&left), vec(&right)]));
  assert_eq!(l1, left_ref.l1_distance(right_ref).expect("kernel"));

  let cosine = as_f64(eval(
    &registry,
    "cosine_distance",
    &[vec(&left), vec(&right)],
  ));
  assert_eq!(cosine, left_ref.cosine_distance(right_ref).expect("kernel"));
}

#[test]
fn parse_and_validation_error_code() {
  let registry = registry();

  assert_eq!(
    sqlstate(eval(&registry, "l2_distance", &[text("1,2"), text("1,2")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "l2_distance",
      &[text("[1,,2]"), text("[1,2]")]
    )),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[text("[]")])),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[vec(&[])])),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[vec(&[f32::NAN])])),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[text("[NaN]")])),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[text("[inf]")])),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[vec(&[1.0; 16_001])])),
    "54000"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "l2_distance",
      &[vec(&[1.0, 2.0]), vec(&[1.0])]
    )),
    "22000"
  );
}

#[test]
fn kernel_rejects_empty_and_oversized_dimension() {
  let registry = registry();
  let empty = vec(&[]);
  let oversized = vec(&[1.0; 16_001]);

  for name in ["l2_distance", "cosine_distance"] {
    assert_eq!(
      sqlstate(eval(&registry, name, &[empty.clone(), empty.clone()])),
      "22000",
      "{name} must reject empty vectors"
    );
    assert_eq!(
      sqlstate(eval(
        &registry,
        name,
        &[oversized.clone(), oversized.clone()]
      )),
      "54000",
      "{name} must reject oversized vectors"
    );
  }

  for name in ["vector_norm", "l2_normalize"] {
    assert_eq!(
      sqlstate(eval(&registry, name, from_ref(&empty))),
      "22000",
      "{name} must reject empty vectors"
    );
    assert_eq!(
      sqlstate(eval(&registry, name, from_ref(&oversized))),
      "54000",
      "{name} must reject oversized vectors"
    );
  }
}

#[test]
fn subvector_clips_like_pgvector() {
  let registry = registry();
  let source = vec(&[1.0, 2.0, 3.0, 4.0, 5.0]);

  let clipped = eval(
    &registry,
    "subvector",
    &[source.clone(), OwnedDatum::Int4(2), OwnedDatum::Int4(10)],
  );
  assert_eq!(as_vec(clipped), vec![2.0, 3.0, 4.0, 5.0]);

  let negative_start = eval(
    &registry,
    "subvector",
    &[source.clone(), OwnedDatum::Int4(0), OwnedDatum::Int4(3)],
  );
  assert_eq!(as_vec(negative_start), vec![1.0, 2.0]);

  let exact = eval(
    &registry,
    "subvector",
    &[source.clone(), OwnedDatum::Int4(1), OwnedDatum::Int4(3)],
  );
  assert_eq!(as_vec(exact), vec![1.0, 2.0, 3.0]);

  let tail = eval(
    &registry,
    "subvector",
    &[source.clone(), OwnedDatum::Int4(5), OwnedDatum::Int4(1)],
  );
  assert_eq!(as_vec(tail), vec![5.0]);

  assert_eq!(
    sqlstate(eval(
      &registry,
      "subvector",
      &[source.clone(), OwnedDatum::Int4(6), OwnedDatum::Int4(1)]
    )),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "subvector",
      &[source.clone(), OwnedDatum::Int4(1), OwnedDatum::Int4(0)]
    )),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "subvector",
      &[
        source.clone(),
        OwnedDatum::Int8(i64::MAX),
        OwnedDatum::Int4(1)
      ]
    )),
    "22003"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "subvector",
      &[source, text("1"), OwnedDatum::Int4(1)]
    )),
    "22023"
  );
}

#[test]
fn l2_normalize_has_no_negative_zero() {
  let registry = registry();

  let zero = as_vec(eval(&registry, "l2_normalize", &[vec(&[-0.0, 0.0])]));
  assert_eq!(zero, vec![0.0, 0.0]);
  assert!(zero.iter().all(|value| value.to_bits() == 0));

  let underflow = as_vec(eval(&registry, "l2_normalize", &[vec(&[-1.0e-30, 1.0e30])]));
  assert!(
    underflow
      .iter()
      .all(|value| !(*value == 0.0 && value.is_sign_negative()))
  );

  let normalized = as_vec(eval(&registry, "l2_normalize", &[vec(&[3.0, 4.0])]));
  assert!((normalized[0] - 0.6).abs() < 1e-6);
  assert!((normalized[1] - 0.8).abs() < 1e-6);
}

#[test]
fn text_parse_normalizes_negative_zero() {
  let registry = registry();
  let result = as_vec(eval(
    &registry,
    "subvector",
    &[
      text("[-0.0, 1.0]"),
      OwnedDatum::Int4(1),
      OwnedDatum::Int4(2),
    ],
  ));
  assert_eq!(result[0].to_bits(), 0.0_f32.to_bits());
  assert_eq!(result[1], 1.0);
}

#[test]
fn binary_quantize() {
  let registry = registry();
  let quantized = eval(&registry, "binary_quantize", &[vec(&[1.0, -1.0, 0.0])]).expect("quantize");
  assert_eq!(quantized, OwnedDatum::Text("100".into()));
}

#[test]
fn catalog_metadata_and_operator_name() {
  let registry = registry();

  for opclass in ["vector_l1_ops", "halfvec_l1_ops"] {
    assert!(
      registry
        .index_am("hnsw")
        .expect("hnsw")
        .opclass_li
        .iter()
        .any(|value| value == opclass),
      "hnsw is missing {opclass}"
    );
  }
  for opclass in ["halfvec_l2_ops", "halfvec_cosine_ops", "halfvec_ip_ops"] {
    assert!(
      registry
        .index_am("ivfflat")
        .expect("ivfflat")
        .opclass_li
        .iter()
        .any(|value| value == opclass),
      "ivfflat is missing {opclass}"
    );
  }

  assert_eq!(registry.get_guc("hnsw.ef_search"), Some("40"));
  assert_eq!(registry.get_guc("ivfflat.probes"), Some("1"));
  assert_eq!(registry.get_guc("hnsw.iterative_scan"), Some("off"));
  assert_eq!(registry.get_guc("ivfflat.iterative_scan"), Some("off"));

  let op = registry
    .resolve_op("<#>", Some(SqlType::Vector), SqlType::Vector)
    .expect("<#> operator");
  assert_eq!(op.func_name, "vector_negative_inner_product");
  assert!(
    registry
      .resolve_func("vector_negative_inner_product", 2)
      .is_some()
  );
  assert!(
    registry
      .resolve_func("vector_neg_inner_product", 2)
      .is_none()
  );
}

#[test]
fn wrong_arity_is_rejected() {
  let registry = registry();
  assert!(registry.resolve_func("l2_distance", 1).is_none());
  assert!(registry.resolve_func("vector_dims", 2).is_none());

  let func = registry
    .resolve_func("l2_distance", 2)
    .expect("l2_distance")
    .clone();
  let mut host = LocalPluginCallCtx::default();
  let error = func
    .eval_scalar(&[vec(&[1.0])], &mut host)
    .expect_err("arity mismatch must fail");
  assert_eq!(err_sqlstate(&error), "42883");
}
