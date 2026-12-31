//! Integration tests for `citext`, `unaccent` and `fuzzystrmatch`.

#![cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]

#[cfg(feature = "citext")]
use anydb_plugin::CitextPlugin;
#[cfg(feature = "fuzzystrmatch")]
use anydb_plugin::FuzzyStrMatchPlugin;
#[cfg(feature = "unaccent")]
use anydb_plugin::UnaccentPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, SqlArrayRef, err_sqlstate};
use anydb_spi_plugin::{PgPlugin, PluginResult};
use anydb_spi_type::OwnedDatum;
#[cfg(feature = "citext")]
use anydb_spi_type::SqlType;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn all_registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  #[cfg(feature = "citext")]
  registry.register_builtin(CitextPlugin);
  #[cfg(feature = "unaccent")]
  registry.register_builtin(UnaccentPlugin);
  #[cfg(feature = "fuzzystrmatch")]
  registry.register_builtin(FuzzyStrMatchPlugin);
  #[cfg(feature = "citext")]
  registry
    .install_builtin("citext", None, None, false, false)
    .unwrap();
  #[cfg(feature = "unaccent")]
  registry
    .install_builtin("unaccent", None, None, false, false)
    .unwrap();
  #[cfg(feature = "fuzzystrmatch")]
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

#[cfg(any(feature = "unaccent", feature = "fuzzystrmatch"))]
fn int(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn as_text(datum: OwnedDatum) -> String {
  match datum {
    OwnedDatum::Text(value) => value.as_ref().to_owned(),
    other => panic!("expected text, got {other:?}"),
  }
}

#[cfg(any(feature = "citext", feature = "fuzzystrmatch"))]
fn as_int(datum: OwnedDatum) -> i32 {
  match datum {
    OwnedDatum::Int4(value) => value,
    other => panic!("expected int4, got {other:?}"),
  }
}

#[cfg(feature = "citext")]
fn as_bool(datum: OwnedDatum) -> bool {
  match datum {
    OwnedDatum::Bool(value) => value,
    other => panic!("expected bool, got {other:?}"),
  }
}

#[cfg(feature = "fuzzystrmatch")]
fn as_array(datum: OwnedDatum) -> Vec<String> {
  match datum {
    OwnedDatum::Array(array) => {
      let view = SqlArrayRef::from_ref(array.as_view()).unwrap();
      (0..view.len())
        .map(|idx| view.get_str(idx).unwrap_or("").to_owned())
        .collect()
    }
    other => panic!("expected array, got {other:?}"),
  }
}

#[cfg(feature = "citext")]
#[test]
fn citext_comparison_hash_and_extrema() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  assert!(as_bool(
    eval(
      &registry,
      "citext_eq",
      &[text("Admin"), text("admin")],
      &mut host
    )
    .unwrap()
  ));
  assert!(as_bool(
    eval(
      &registry,
      "citext_ne",
      &[text("Admin"), text("root")],
      &mut host
    )
    .unwrap()
  ));
  assert!(as_bool(
    eval(
      &registry,
      "citext_lt",
      &[text("apple"), text("Banana")],
      &mut host
    )
    .unwrap()
  ));
  assert!(as_bool(
    eval(
      &registry,
      "citext_le",
      &[text("Apple"), text("apple")],
      &mut host
    )
    .unwrap()
  ));
  assert_eq!(
    as_int(
      eval(
        &registry,
        "citext_cmp",
        &[text("Apple"), text("apple")],
        &mut host
      )
      .unwrap()
    ),
    0
  );
  assert_eq!(
    as_int(
      eval(
        &registry,
        "citext_pattern_cmp",
        &[text("Apple"), text("banana")],
        &mut host
      )
      .unwrap()
    ),
    -1
  );
  assert_eq!(
    as_text(
      eval(
        &registry,
        "citext_smaller",
        &[text("Apple"), text("banana")],
        &mut host
      )
      .unwrap()
    ),
    "Apple"
  );
  assert_eq!(
    as_text(
      eval(
        &registry,
        "citext_larger",
        &[text("Apple"), text("banana")],
        &mut host
      )
      .unwrap()
    ),
    "banana"
  );

  let hash_a = as_int(eval(&registry, "citext_hash", &[text("Admin")], &mut host).unwrap());
  let hash_b = as_int(eval(&registry, "citext_hash", &[text("admin")], &mut host).unwrap());
  assert_eq!(hash_a, hash_b);
  let ext_a = eval(
    &registry,
    "citext_hash_extended",
    &[text("Admin"), OwnedDatum::Int8(7)],
    &mut host,
  )
  .unwrap();
  let ext_b = eval(
    &registry,
    "citext_hash_extended",
    &[text("Admin"), OwnedDatum::Int8(8)],
    &mut host,
  )
  .unwrap();
  assert_ne!(ext_a, ext_b);

  let plugin = CitextPlugin;
  let op_symbol_li: Vec<&str> = plugin.op_li().iter().map(|op| op.symbol.as_ref()).collect();
  for symbol in ["~<~", "~<=~", "~>=~", "~>~"] {
    assert!(op_symbol_li.contains(&symbol), "missing operator {symbol}");
  }
  let opclass_li = plugin.index_am_li();
  let btree = opclass_li
    .iter()
    .find(|am| am.name == "btree")
    .expect("btree opclasses");
  assert!(btree.opclass_li.iter().any(|name| name == "citext_ops"));
  assert!(
    btree
      .opclass_li
      .iter()
      .any(|name| name == "citext_pattern_ops")
  );
  assert_eq!(plugin.manifest().default_version, "1.8");
}

#[cfg(feature = "citext")]
#[test]
fn citext_like_and_operators_resolve_on_the_logical_type() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  // `~~` and `~~*` both match case-insensitively, so `citext` keeps its
  // logical type instead of degrading to `text`.
  for pattern in ["al%", "%LIC%", "a_ice", "ALICE"] {
    assert!(as_bool(
      eval(
        &registry,
        "citext_like_ci",
        &[text("Alice"), text(pattern)],
        &mut host
      )
      .unwrap()
    ));
  }
  assert!(!as_bool(
    eval(
      &registry,
      "citext_like_ci",
      &[text("Alice"), text("bob%")],
      &mut host
    )
    .unwrap()
  ));

  let like = registry
    .resolve_op("~~", Some(SqlType::Citext), SqlType::Citext)
    .expect("citext LIKE operator");
  assert_eq!(like.func_name, "citext_like_ci");
  let like_insensitive = registry
    .resolve_op("~~*", Some(SqlType::Citext), SqlType::Citext)
    .expect("citext ILIKE operator");
  assert_eq!(like_insensitive.func_name, "citext_like_ci");
  let literal_like = registry
    .resolve_op("~~", Some(SqlType::Citext), SqlType::Unknown)
    .expect("citext LIKE with an untyped literal");
  assert_eq!(literal_like.right_ty, SqlType::Citext);
  let eq = registry
    .resolve_op("=", Some(SqlType::Citext), SqlType::Unknown)
    .expect("citext equality");
  assert_eq!(eq.func_name, "citext_eq");
}

#[cfg(feature = "unaccent")]
#[test]
fn unaccent_uses_static_rule_without_decomposing_cjk() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("Éléphant")], &mut host).unwrap()),
    "Elephant"
  );
  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("℃")], &mut host).unwrap()),
    "°C"
  );
  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("1½")], &mut host).unwrap()),
    "1 1/2"
  );
  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("ħ ŧ ı")], &mut host).unwrap()),
    "h t i"
  );
  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("한글")], &mut host).unwrap()),
    "한글"
  );
  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("がっこう")], &mut host).unwrap()),
    "がっこう"
  );
  assert_eq!(
    as_text(eval(&registry, "unaccent", &[text("й")], &mut host).unwrap()),
    "й"
  );

  // Exercise both sides of every stored table slice boundary.
  let boundary_li = [
    ("\u{a1}", "!"),
    ("\u{1e49}", "n"),
    ("\u{1e4a}", "N"),
    ("\u{2c6c}", "z"),
    ("\u{2c6e}", "M"),
    ("\u{1d537}", "z"),
    ("\u{1d538}", "A"),
    ("\u{1f129}", "(Z)"),
  ];
  for (input, expected) in boundary_li {
    assert_eq!(
      as_text(eval(&registry, "unaccent", &[text(input)], &mut host).unwrap()),
      expected,
      "{input}"
    );
  }

  assert_eq!(
    as_text(
      eval(
        &registry,
        "unaccent",
        &[text("public.unaccent"), text("É")],
        &mut host
      )
      .unwrap()
    ),
    "E"
  );
  // A relocated extension installs the dictionary under a different schema.
  assert_eq!(
    as_text(
      eval(
        &registry,
        "unaccent",
        &[text("ext_schema.unaccent"), text("É")],
        &mut host
      )
      .unwrap()
    ),
    "E"
  );
  assert!(
    eval(
      &registry,
      "unaccent",
      &[text("missing"), text("É")],
      &mut host
    )
    .is_err()
  );
  assert!(eval(&registry, "unaccent", &[int(1), text("É")], &mut host).is_err());
}

#[cfg(feature = "fuzzystrmatch")]
#[test]
fn soundex_and_difference_match_postgres() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  assert_eq!(
    as_text(eval(&registry, "soundex", &[text("Robert")], &mut host).unwrap()),
    "R163"
  );
  assert_eq!(
    as_text(eval(&registry, "soundex", &[text("Ashcraft")], &mut host).unwrap()),
    "A226"
  );
  assert_eq!(
    as_text(eval(&registry, "soundex", &[text("b b")], &mut host).unwrap()),
    "B100"
  );
  assert_eq!(
    as_text(
      eval(
        &registry,
        "text_soundex",
        &[text("hello world!")],
        &mut host
      )
      .unwrap()
    ),
    "H464"
  );
  // Letter-less input renders the all-zero code buffer as an empty string,
  // matching `cstring_to_text` on the upstream `\0\0\0\0` result.
  for input in ["", "123", "!!!"] {
    assert_eq!(
      as_text(eval(&registry, "soundex", &[text(input)], &mut host).unwrap()),
      "",
      "{input:?}"
    );
  }

  assert_eq!(
    as_int(
      eval(
        &registry,
        "difference",
        &[text("Anne"), text("Ann")],
        &mut host
      )
      .unwrap()
    ),
    4
  );
  assert_eq!(
    as_int(
      eval(
        &registry,
        "difference",
        &[text("Anne"), text("Andrew")],
        &mut host
      )
      .unwrap()
    ),
    2
  );
  assert_eq!(
    as_int(eval(&registry, "difference", &[text(""), text("")], &mut host).unwrap()),
    4
  );
}

#[cfg(feature = "fuzzystrmatch")]
#[test]
fn metaphone_matches_postgres_rule() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  let case_li = [
    ("GUMBO", "KM"),
    ("HELLO", "HL"),
    ("AEON", "EN"),
    ("WHALE", "HL"),
    ("LAUGH", "LF"),
  ];
  for (input, expected) in case_li {
    assert_eq!(
      as_text(eval(&registry, "metaphone", &[text(input), int(4)], &mut host).unwrap()),
      expected,
      "{input}"
    );
  }

  // Empty input returns an empty string before any limit check.
  assert_eq!(
    as_text(eval(&registry, "metaphone", &[text(""), int(0)], &mut host).unwrap()),
    ""
  );
  // The input limit fires before the output limit, like the upstream order.
  let long = "a".repeat(256);
  let error = eval(&registry, "metaphone", &[text(&long), int(0)], &mut host).unwrap_err();
  assert_eq!(err_sqlstate(&error), "22023");
  let error = eval(&registry, "metaphone", &[text("WHALE"), int(0)], &mut host).unwrap_err();
  assert_eq!(err_sqlstate(&error), "2200F");
  let error = eval(
    &registry,
    "metaphone",
    &[text("WHALE"), int(300)],
    &mut host,
  )
  .unwrap_err();
  assert_eq!(err_sqlstate(&error), "22023");
}

#[cfg(feature = "fuzzystrmatch")]
#[test]
fn double_metaphone_returns_primary_and_alternate_code() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  let case_li = [
    ("gumbo", "KMP", "KMP"),
    ("Smith", "SM0", "XMT"),
    ("sugar", "XKR", "SKR"),
  ];
  for (input, primary, alternate) in case_li {
    assert_eq!(
      as_text(eval(&registry, "dmetaphone", &[text(input)], &mut host).unwrap()),
      primary,
      "{input} primary"
    );
    assert_eq!(
      as_text(eval(&registry, "dmetaphone_alt", &[text(input)], &mut host).unwrap()),
      alternate,
      "{input} alternate"
    );
  }
}

#[cfg(feature = "fuzzystrmatch")]
#[test]
fn levenshtein_handles_bound_cost_and_overflow() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  let distance = |args: &[OwnedDatum], host: &mut LocalPluginCallCtx<'_>| {
    as_int(eval(&registry, "levenshtein", args, host).unwrap())
  };
  assert_eq!(distance(&[text("GUMBO"), text("GAMBOL")], &mut host), 2);
  assert_eq!(
    distance(
      &[text("GUMBO"), text("GAMBOL"), int(2), int(1), int(1)],
      &mut host
    ),
    3
  );
  assert_eq!(
    distance(
      &[
        text("GUMBO"),
        text("GAMBOL"),
        int(1),
        int(1),
        int(2_000_000_000)
      ],
      &mut host
    ),
    3
  );
  assert_eq!(
    distance(
      &[text("ab"), text("cd"), int(1), int(1), int(i32::MAX)],
      &mut host
    ),
    4
  );
  let error = eval(
    &registry,
    "levenshtein",
    &[
      text("GUMBO"),
      text("GAMBOL"),
      int(2_000_000_000),
      int(2_000_000_000),
      int(2_000_000_000),
    ],
    &mut host,
  )
  .unwrap_err();
  assert_eq!(err_sqlstate(&error), "22003");
  // Upstream passes costs through unvalidated, so a negative cost is not an
  // error; the algorithm simply runs with it.
  let negative_cost = distance(
    &[text("ab"), text("cd"), int(-1), int(1), int(1)],
    &mut host,
  );
  assert!(negative_cost <= 2, "negative insert cost stays accepted");

  assert_eq!(
    as_int(
      eval(
        &registry,
        "levenshtein_less_equal",
        &[text("extensive"), text("exhaustive"), int(2)],
        &mut host
      )
      .unwrap()
    ),
    3
  );
  assert_eq!(
    as_int(
      eval(
        &registry,
        "levenshtein_less_equal",
        &[text("extensive"), text("exhaustive"), int(4)],
        &mut host
      )
      .unwrap()
    ),
    4
  );
  assert_eq!(
    as_int(
      eval(
        &registry,
        "levenshtein_less_equal",
        &[
          text("aaa"),
          text("aaaaa"),
          int(1_073_741_824),
          int(0),
          int(1_073_741_824),
          int(10)
        ],
        &mut host
      )
      .unwrap()
    ),
    11
  );
  // A negative bound means "exact distance", so the full answer comes back.
  assert_eq!(
    as_int(
      eval(
        &registry,
        "levenshtein_less_equal",
        &[text("kitten"), text("sitting"), int(-1)],
        &mut host
      )
      .unwrap()
    ),
    3
  );
  assert_eq!(
    as_int(
      eval(
        &registry,
        "levenshtein_less_equal",
        &[
          text("kitten"),
          text("sitting"),
          int(1),
          int(1),
          int(1),
          int(-1),
        ],
        &mut host
      )
      .unwrap()
    ),
    3
  );
  assert_eq!(
    as_int(
      eval(
        &registry,
        "levenshtein_less_equal",
        &[text("kitten"), text("sitting"), int(i32::MAX)],
        &mut host
      )
      .unwrap()
    ),
    3
  );
  let long = "a".repeat(256);
  let error = eval(
    &registry,
    "levenshtein",
    &[text(&long), text("b")],
    &mut host,
  )
  .unwrap_err();
  assert_eq!(err_sqlstate(&error), "22023");
}

#[cfg(feature = "fuzzystrmatch")]
#[test]
fn daitch_mokotoff_matches_postgres_example() {
  let registry = all_registry();
  let mut host = LocalPluginCallCtx::default();

  type DaitchCase<'a> = (&'a str, &'a [&'a str]);
  let case_li: [DaitchCase<'_>; 8] = [
    ("Augsburg", &["054795"]),
    ("Breuer", &["791900"]),
    ("Freud", &["793000"]),
    ("Halberstadt", &["587943", "587433"]),
    ("Chernowitz", &["596740", "496740"]),
    ("Berlin", &["798600"]),
    ("BESST", &["743000"]),
    (
      "CJC",
      &["550000", "540000", "545000", "450000", "400000", "440000"],
    ),
  ];
  for (input, expected) in case_li {
    let actual = as_array(eval(&registry, "daitch_mokotoff", &[text(input)], &mut host).unwrap());
    assert_eq!(actual, expected, "{input}");
  }
  assert!(matches!(
    eval(&registry, "daitch_mokotoff", &[text("!!!")], &mut host).unwrap(),
    OwnedDatum::Null
  ));
}

fn check_handlers<P: PgPlugin>(plugin: P, host: &mut LocalPluginCallCtx<'_>) {
  for def in plugin.func_li() {
    assert!(
      plugin.invoke_scalar(&def.name, &[], host).is_err(),
      "{} accepted zero arguments",
      def.name
    );
  }
}

#[test]
fn every_text_handler_rejects_missing_argument() {
  let mut host = LocalPluginCallCtx::default();
  #[cfg(feature = "citext")]
  check_handlers(CitextPlugin, &mut host);
  #[cfg(feature = "unaccent")]
  check_handlers(UnaccentPlugin, &mut host);
  #[cfg(feature = "fuzzystrmatch")]
  check_handlers(FuzzyStrMatchPlugin, &mut host);
}
