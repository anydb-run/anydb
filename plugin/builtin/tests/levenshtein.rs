//! Integration tests for the `fuzzystrmatch` levenshtein kernel.

#![cfg(feature = "fuzzystrmatch")]

use anydb_plugin::FuzzyStrMatchPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::OwnedDatum;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn all_registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(FuzzyStrMatchPlugin);
  registry
    .install_builtin("fuzzystrmatch", None, None, false, false)
    .unwrap();
  registry
}

fn eval(
  registry: &PluginRegistry,
  name: &str,
  arg_li: &[OwnedDatum],
  host: &mut LocalPluginCallCtx<'_>,
) -> PluginResult<OwnedDatum> {
  registry
    .resolve_func(name, arg_li.len())
    .expect("function is registered with this arity")
    .invoke_scalar(&borrow_args(arg_li), host)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn as_int(datum: OwnedDatum) -> i32 {
  match datum {
    OwnedDatum::Int4(value) => value,
    other => panic!("expected int4, got {other:?}"),
  }
}

#[cfg(feature = "fuzzystrmatch")]
#[test]
fn levenshtein_kernel_covers_edges_and_multibyte() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  let call = |name: &str, args: &[OwnedDatum], host: &mut LocalPluginCallCtx<'_>| {
    as_int(eval(&registry, name, args, host).unwrap())
  };

  // Short inputs across all four signatures.
  assert_eq!(
    call("levenshtein", &[text("kitten"), text("sitting")], &mut host),
    3
  );
  assert_eq!(
    call(
      "levenshtein",
      &[text("kitten"), text("sitting"), int(1), int(1), int(1)],
      &mut host
    ),
    3
  );
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text("kitten"), text("sitting"), int(2)],
      &mut host
    ),
    3
  );
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[
        text("kitten"),
        text("sitting"),
        int(1),
        int(1),
        int(1),
        int(2)
      ],
      &mut host
    ),
    3
  );

  // Long shared prefix keeps the exact answer while exercising banded pruning.
  let prefix = "a".repeat(230);
  let left = format!("{prefix}kitten");
  let right = format!("{prefix}sitting");
  assert_eq!(
    call("levenshtein", &[text(&left), text(&right)], &mut host),
    3
  );
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text(&left), text(&right), int(2)],
      &mut host
    ),
    3
  );
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text(&left), text(&right), int(3)],
      &mut host
    ),
    3
  );

  // 255-character low-bound sample with differences at every position.
  let long_left = "a".repeat(255);
  let long_right = "b".repeat(255);
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text(&long_left), text(&long_right), int(1)],
      &mut host
    ),
    2
  );
  assert_eq!(
    call(
      "levenshtein",
      &[text(&long_left), text(&long_right)],
      &mut host
    ),
    255
  );

  // Multibyte characters count as single symbols, and bytes above the
  // 255-byte boundary stay valid while they fit the character limit.
  assert_eq!(
    call("levenshtein", &[text("café"), text("cafe")], &mut host),
    1
  );
  assert_eq!(
    call(
      "levenshtein",
      &[text("中文测试"), text("中文考试")],
      &mut host
    ),
    1
  );
  assert_eq!(
    call("levenshtein", &[text("😀a"), text("😀b")], &mut host),
    1
  );
  let cjk_left = "中".repeat(255);
  let cjk_right = "文".repeat(255);
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text(&cjk_left), text(&cjk_right), int(1)],
      &mut host
    ),
    2
  );
  let cjk_over = "中".repeat(256);
  let error = eval(
    &registry,
    "levenshtein",
    &[text(&cjk_over), text("文")],
    &mut host,
  )
  .unwrap_err();
  assert_eq!(err_sqlstate(&error), "22023");

  // Zero weights resolve without falling back to the signed matrix.
  assert_eq!(
    call(
      "levenshtein",
      &[text("abc"), text("xyz"), int(0), int(0), int(5)],
      &mut host
    ),
    0
  );
  assert_eq!(
    call(
      "levenshtein",
      &[text("abc"), text("ab"), int(2), int(3), int(0)],
      &mut host
    ),
    3
  );
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text("abc"), text("ab"), int(2), int(3), int(0), int(2)],
      &mut host
    ),
    3
  );

  // Negative weights keep signed arithmetic and never convert to unsigned.
  assert_eq!(
    call(
      "levenshtein",
      &[text("ab"), text("cd"), int(-1), int(1), int(1)],
      &mut host
    ),
    0
  );
  assert_eq!(
    call(
      "levenshtein_less_equal",
      &[text("ab"), text("cd"), int(-1), int(1), int(1), int(-1)],
      &mut host
    ),
    0
  );
  assert_eq!(
    call(
      "levenshtein",
      &[text("ab"), text(""), int(1), int(-1), int(1)],
      &mut host
    ),
    -2
  );
}
