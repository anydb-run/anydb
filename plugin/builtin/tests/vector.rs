//! Integration tests for the built-in `vector` (`pgvector`) extension provider.

use core::f32::consts::FRAC_1_SQRT_2;
use std::slice::from_ref;

use anydb_plugin::PgVectorPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::{PgPlugin, PluginErr, PluginResult};
use anydb_spi_type::{OwnedBit, OwnedDatum, SqlType};
use anydb_tuple::VectorFloat32Ref;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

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
    .invoke_scalar(&borrow_args(arg_li), &mut host)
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

/// Diagnostic message of a failed evaluation.
fn diag_msg(result: PluginResult<OwnedDatum>) -> String {
  match result.expect_err("expected an error") {
    PluginErr::Diag(diag) => diag.msg.to_string(),
    other => panic!("expected a diagnostic, got {other:?}"),
  }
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

  let spherical = as_f64(eval(
    &registry,
    "vector_spherical_distance",
    &[vec(&[1.0, 0.0]), vec(&[0.0, 1.0])],
  ));
  assert!((spherical - 0.5).abs() < 1e-12);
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
fn vector_in_follows_pgvector_rules() {
  let registry = registry();

  assert_eq!(
    as_vec(eval(&registry, "vector_in", &[text("[1,2.5,-3]")])),
    vec![1.0, 2.5, -3.0]
  );
  assert_eq!(
    as_vec(eval(&registry, "vector_in", &[text("  [ 1.5 , 2\t] ")])),
    vec![1.5, 2.0]
  );
  assert_eq!(
    as_vec(eval(&registry, "vector_in", &[text("[.5, 1., +2]")])),
    vec![0.5, 1.0, 2.0]
  );
  // ASCII whitespace only: a non-breaking space is not a separator.
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1\u{a0},2]")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("1,2")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1,]")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1,,2]")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1,2")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1,2] junk")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[abc]")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1 2]")])),
    "22P02"
  );

  assert_eq!(
    diag_msg(eval(&registry, "vector_in", &[text("[1,2] junk")])),
    "invalid input syntax for type vector: \"[1,2] junk\""
  );
}

#[test]
fn vector_in_reports_upstream_range_and_finite_errors() {
  let registry = registry();

  // Overflow beyond float4: 22003 carrying the offending token.
  let overflow = eval(&registry, "vector_in", &[text("[1,1e40]")]);
  assert_eq!(sqlstate(overflow), "22003");
  assert_eq!(
    diag_msg(eval(&registry, "vector_in", &[text("[1,1e40]")])),
    "\"1e40\" is out of range for type vector"
  );
  assert_eq!(
    diag_msg(eval(&registry, "vector_in", &[text("[-1e40]")])),
    "\"-1e40\" is out of range for type vector"
  );

  // Literal infinity spellings: 22000.
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[inf]")])),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[-Infinity]")])),
    "22000"
  );
  assert_eq!(
    diag_msg(eval(&registry, "vector_in", &[text("[inf]")])),
    "infinite value not allowed in vector"
  );

  // NaN: 22000.
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[NaN]")])),
    "22000"
  );
  assert_eq!(
    diag_msg(eval(&registry, "vector_in", &[text("[nan]")])),
    "NaN not allowed in vector"
  );

  // Underflow is not a range error and empty brackets miss the minimum.
  assert_eq!(
    as_vec(eval(&registry, "vector_in", &[text("[1e-400]")])),
    vec![0.0]
  );
  assert_eq!(
    diag_msg(eval(&registry, "vector_in", &[text("[]")])),
    "vector must have at least 1 dimension"
  );
}

#[test]
fn parse_and_validation_error_code() {
  let registry = registry();

  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("1,2")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[1,,2]")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_in", &[text("[]")])),
    "22000"
  );
  // Vector functions take the `vector` type; untyped text is a type mismatch.
  assert_eq!(
    sqlstate(eval(
      &registry,
      "l2_distance",
      &[text("[1,2]"), text("[1,2]")]
    )),
    "42804"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[text("[1,2]")])),
    "42804"
  );
  assert_eq!(
    sqlstate(eval(&registry, "vector_dims", &[vec(&[])])),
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
  assert_eq!(
    diag_msg(eval(
      &registry,
      "l2_distance",
      &[vec(&[1.0, 2.0]), vec(&[1.0])]
    )),
    "different vector dimensions 2 and 1"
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
  // The declared parameter types are int4; a bigint argument is a type
  // mismatch (the SQL binder would cast or reject it before the call).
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
    "42804"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "subvector",
      &[source, text("1"), OwnedDatum::Int4(1)]
    )),
    "42804"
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

  // Zero vector stays a zero vector; an overflowing normalization is 22003.
  assert_eq!(
    as_vec(eval(&registry, "l2_normalize", &[vec(&[0.0, 0.0])])),
    vec![0.0, 0.0]
  );
  // The norm accumulates in `float8`, so extreme magnitudes stay exact.
  for extreme in [[1.0e38_f32, 1.0e38], [1.0e-39, 1.0e-39]] {
    let normalized = as_vec(eval(&registry, "l2_normalize", &[vec(&extreme)]));
    assert!((normalized[0] - FRAC_1_SQRT_2).abs() < 1e-6);
    assert!((normalized[1] - FRAC_1_SQRT_2).abs() < 1e-6);
  }
}

#[test]
fn text_parse_preserves_negative_zero() {
  let registry = registry();
  let result = as_vec(eval(&registry, "vector_in", &[text("[-0.0, 1.0]")]));
  assert_eq!(result[0].to_bits(), (-0.0_f32).to_bits());
  assert_eq!(result[1], 1.0);
}

#[test]
fn vector_out_renders_canonical_text() {
  let registry = registry();
  let out = eval(&registry, "vector_out", &[vec(&[1.0, 2.5, -3.0])]).expect("vector_out");
  assert_eq!(out, OwnedDatum::Text("[1,2.5,-3]".into()));

  let roundtrip = as_vec(eval(&registry, "vector_in", &[text("[1,2.5,-3]")]));
  assert_eq!(roundtrip, vec![1.0, 2.5, -3.0]);
}

#[test]
fn binary_quantize_returns_bit() {
  let registry = registry();
  let quantized = eval(&registry, "binary_quantize", &[vec(&[1.0, -1.0, 0.0])]).expect("quantize");
  let expected = OwnedBit::from_bits(3, &[0b1000_0000]).expect("bit value");
  assert_eq!(quantized, OwnedDatum::Bit(expected));

  // Nine bits spill into a second byte; trailing padding stays zero.
  let long = eval(&registry, "binary_quantize", &[vec(&[1.0; 9])]).expect("quantize long");
  let expected_long = OwnedBit::from_bits(9, &[0xFF, 0x80]).expect("bit value long");
  assert_eq!(long, OwnedDatum::Bit(expected_long));
}

#[test]
fn arithmetic_matches_pgvector_overflow_rules() {
  let registry = registry();

  assert_eq!(
    as_vec(eval(
      &registry,
      "vector_add",
      &[vec(&[1.0, 2.0]), vec(&[3.0, 4.0])]
    )),
    vec![4.0, 6.0]
  );
  assert_eq!(
    as_vec(eval(
      &registry,
      "vector_sub",
      &[vec(&[1.0, 2.0]), vec(&[3.0, 4.0])]
    )),
    vec![-2.0, -2.0]
  );
  assert_eq!(
    as_vec(eval(
      &registry,
      "vector_mul",
      &[vec(&[1.5, -2.0]), vec(&[2.0, 3.0])]
    )),
    vec![3.0, -6.0]
  );
  assert_eq!(
    as_vec(eval(
      &registry,
      "vector_concat",
      &[vec(&[1.0]), vec(&[2.0, 3.0])]
    )),
    vec![1.0, 2.0, 3.0]
  );

  let f32_max = f32::MAX;
  assert_eq!(
    sqlstate(eval(
      &registry,
      "vector_add",
      &[vec(&[f32_max]), vec(&[f32_max])]
    )),
    "22003"
  );
  assert_eq!(
    diag_msg(eval(
      &registry,
      "vector_add",
      &[vec(&[f32_max]), vec(&[f32_max])]
    )),
    "value out of range: overflow"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "vector_mul",
      &[vec(&[1e-30]), vec(&[1e-30])]
    )),
    "22003"
  );
  assert_eq!(
    diag_msg(eval(
      &registry,
      "vector_mul",
      &[vec(&[1e-30]), vec(&[1e-30])]
    )),
    "value out of range: underflow"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "vector_add",
      &[vec(&[1.0]), vec(&[1.0, 2.0])]
    )),
    "22000"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "vector_concat",
      &[vec(&[1.0; 16_000]), vec(&[1.0; 16_000])]
    )),
    "54000"
  );
  assert_eq!(
    diag_msg(eval(
      &registry,
      "vector_concat",
      &[vec(&[1.0; 16_000]), vec(&[1.0; 16_000])]
    )),
    "vector cannot have more than 16000 dimensions"
  );
}

#[test]
fn comparisons_order_elements_before_dimensions() {
  let registry = registry();

  assert_eq!(
    eval(
      &registry,
      "vector_eq",
      &[vec(&[1.0, 2.0]), vec(&[1.0, 2.0])]
    )
    .expect("eq"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(
      &registry,
      "vector_lt",
      &[vec(&[1.0, 5.0]), vec(&[2.0, 0.0])]
    )
    .expect("lt"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "vector_gt", &[vec(&[1.0]), vec(&[1.0, 0.0])]).expect("gt"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval(&registry, "vector_le", &[vec(&[1.0]), vec(&[1.0])]).expect("le"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "vector_ne", &[vec(&[1.0]), vec(&[1.0])]).expect("ne"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval(&registry, "vector_cmp", &[vec(&[1.0]), vec(&[1.0, 2.0])]).expect("cmp"),
    OwnedDatum::Int4(-1)
  );
  // A NaN element compares unequal to everything but does not abort the scan.
  assert_eq!(
    eval(
      &registry,
      "vector_eq",
      &[vec(&[f32::NAN, 1.0]), vec(&[f32::NAN, 1.0])]
    )
    .expect("eq nan"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(
      &registry,
      "vector_gt",
      &[vec(&[f32::NAN, 2.0]), vec(&[f32::NAN, 1.0])]
    )
    .expect("gt nan"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn catalog_metadata_and_operator_name() {
  let registry = registry();

  for opclass in [
    "vector_l1_ops",
    "vector_l2_ops",
    "vector_cosine_ops",
    "vector_ip_ops",
  ] {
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
  for opclass in ["vector_l2_ops", "vector_cosine_ops", "vector_ip_ops"] {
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

  let manifest = registry
    .builtin_manifest("vector")
    .expect("vector manifest");
  assert_eq!(manifest.default_version, "1.0.0");

  assert_eq!(registry.get_guc("hnsw.ef_search"), Some("40"));
  assert_eq!(registry.get_guc("ivfflat.probes"), Some("-1"));
  assert_eq!(
    registry.get_guc("hnsw.iterative_scan"),
    Some("strict_order")
  );
  assert_eq!(registry.get_guc("ivfflat.iterative_scan"), Some("off"));

  let expect_op = |symbol: &str, ret_ty: SqlType, func: &str| {
    let op = registry
      .resolve_op(symbol, Some(SqlType::Vector), SqlType::Vector)
      .unwrap_or_else(|| panic!("missing operator {symbol}"));
    assert_eq!(op.func_name, func);
    assert_eq!(op.ret_ty, ret_ty);
  };
  expect_op("<->", SqlType::Float8, "l2_distance");
  expect_op("<=>", SqlType::Float8, "cosine_distance");
  expect_op("<#>", SqlType::Float8, "vector_negative_inner_product");
  expect_op("<+>", SqlType::Float8, "l1_distance");
  expect_op("+", SqlType::Vector, "vector_add");
  expect_op("-", SqlType::Vector, "vector_sub");
  expect_op("*", SqlType::Vector, "vector_mul");
  expect_op("||", SqlType::Vector, "vector_concat");
  expect_op("<", SqlType::Bool, "vector_lt");
  expect_op("=", SqlType::Bool, "vector_eq");
  expect_op(">", SqlType::Bool, "vector_gt");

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
  assert!(registry.resolve_func("vector_in", 1).is_some());
  assert!(registry.resolve_func("halfvec", 1).is_none());
}

#[test]
fn guc_checks_follow_upstream_ranges() {
  let plugin = PgVectorPlugin;
  let check = |name: &str| {
    plugin
      .guc_li()
      .iter()
      .find(|guc| guc.name == name)
      .unwrap_or_else(|| panic!("missing GUC {name}"))
      .check
      .expect("check hook")
  };

  assert!(check("hnsw.ef_search")("40").is_ok());
  assert!(check("hnsw.ef_search")("0").is_err());
  assert!(check("hnsw.ef_search")("1001").is_err());
  assert!(check("hnsw.max_scan_tuples")("1").is_ok());
  assert!(check("hnsw.max_scan_tuples")("0").is_err());
  assert!(check("hnsw.scan_mem_multiplier")("1").is_ok());
  assert!(check("hnsw.scan_mem_multiplier")("0.5").is_err());
  // The typo'd prefix is not registered at all.
  assert!(
    plugin
      .guc_li()
      .iter()
      .all(|guc| guc.name != "hnws.scan_mem_multiplier")
  );

  assert!(check("ivfflat.probes")("-1").is_ok());
  assert!(check("ivfflat.probes")("0").is_err());
  assert!(check("ivfflat.probes")("32768").is_ok());
  assert!(check("ivfflat.probes")("32769").is_err());
  assert!(check("ivfflat.max_probes")("1").is_ok());
  assert!(check("ivfflat.max_probes")("0").is_err());

  for mode in ["off", "relaxed_order", "strict_order"] {
    assert!(check("hnsw.iterative_scan")(mode).is_ok());
  }
  for mode in ["bogus", "strict", ""] {
    let error = check("hnsw.iterative_scan")(mode).expect_err("invalid hnsw mode");
    assert_eq!(err_sqlstate(&error), "22023");
  }
  for mode in ["off", "relaxed_order"] {
    assert!(check("ivfflat.iterative_scan")(mode).is_ok());
  }
  for mode in ["strict_order", "bogus", ""] {
    let error = check("ivfflat.iterative_scan")(mode).expect_err("invalid ivfflat mode");
    assert_eq!(err_sqlstate(&error), "22023");
  }

  for raw in ["NaN", "nan", "Infinity", "-inf"] {
    let error = check("hnsw.scan_mem_multiplier")(raw).expect_err("non-finite multiplier");
    assert_eq!(err_sqlstate(&error), "22023");
    match error {
      PluginErr::Diag(diag) => {
        assert_eq!(
          diag.msg.to_string(),
          format!("invalid value for parameter \"hnsw.scan_mem_multiplier\": \"{raw}\"")
        );
      }
      other => panic!("expected a diagnostic, got {other:?}"),
    }
  }

  let err = check("hnsw.ef_search")("0").expect_err("range error");
  match err {
    PluginErr::Diag(diag) => {
      assert_eq!(
        diag.msg.to_string(),
        "0 is outside the valid range for parameter \"hnsw.ef_search\" (1 .. 1000)"
      );
    }
    other => panic!("expected a diagnostic, got {other:?}"),
  }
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
    .invoke_scalar(&borrow_args(&[vec(&[1.0])]), &mut host)
    .expect_err("arity mismatch must fail");
  assert_eq!(err_sqlstate(&error), "42883");
}
