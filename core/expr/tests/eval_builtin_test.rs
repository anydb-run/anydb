//! Single-row evaluation: casts, JSON, arrays, regex and formatting built-ins.

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlType};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn eval(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn eval_col_li(
  node_li: &[ExprNode],
  root: ExprId,
  col_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn eval_with_col(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn text_of(datum: &OwnedDatum) -> &str {
  datum.as_datum().as_text().expect("text result")
}
fn array_of(datum: &OwnedDatum) -> String {
  let OwnedDatum::Array(arr) = datum else {
    panic!("array result expected")
  };
  let mut out = Vec::new();
  arr.as_ref().write_pg_text(&mut out);
  String::from_utf8(out).expect("array text is utf-8")
}
fn call(id: FuncId, arg_li: &[ExprId]) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_li.len() as u32,
  }
}

fn binary(op: BinaryOp, left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary { op, left, right }
}
#[test]
fn bytea_escape_and_format_builtin() {
  let node_li = [
    ExprNode::Text("AB"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Bytea,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Bytea(b"AB")
  );

  let node_li = [
    ExprNode::Text("value=%s"),
    ExprNode::Int4(7),
    call(FuncId::Format, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "value=7"
  );

  let node_li = [ExprNode::Int4(0), call(FuncId::Chr, &[ExprId(0)])];
  assert!(eval(&node_li, &[ExprId(0)], ExprId(1)).is_err());
}

#[test]
fn json_negative_array_index_counts_from_the_end() {
  let node_li = [
    ExprNode::Text("[1,2,3]"),
    ExprNode::Text("-1"),
    call(FuncId::JsonbGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "3"
  );
}

#[test]
fn numeric_text_cast_and_regex_replace() {
  let node_li = [
    ExprNode::Text("1.5"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Numeric,
      type_mod: -1,
    },
  ];
  match eval(&node_li, &[], ExprId(1)).unwrap().as_datum() {
    Datum::Numeric(value) => assert_eq!(value.to_string(), "1.5"),
    other => panic!("expected numeric, got {other:?}"),
  }

  let node_li = [
    ExprNode::Text("a1b2"),
    ExprNode::Text(r"\d"),
    ExprNode::Text("#"),
    ExprNode::Text("g"),
    call(
      FuncId::RegexpReplace,
      &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
    ),
  ];
  assert_eq!(
    text_of(
      &eval(
        &node_li,
        &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
        ExprId(4)
      )
      .unwrap()
    ),
    "a#b#"
  );

  let node_li = [
    ExprNode::Text("a"),
    ExprNode::Text("-"),
    ExprNode::Text("b"),
    ExprNode::Text("c"),
    call(
      FuncId::ConcatWs,
      &[ExprId(1), ExprId(0), ExprId(2), ExprId(3)],
    ),
  ];
  assert_eq!(
    text_of(
      &eval(
        &node_li,
        &[ExprId(1), ExprId(0), ExprId(2), ExprId(3)],
        ExprId(4)
      )
      .unwrap()
    ),
    "a-b-c"
  );

  // `concat` accepts any argument type and renders its output text form.
  let node_li = [
    ExprNode::Int4(7),
    ExprNode::Text(":"),
    ExprNode::Float8(1.5),
    call(FuncId::Concat, &[ExprId(0), ExprId(1), ExprId(2)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3)).unwrap()),
    "7:1.5"
  );
}

#[test]
fn regex_operator_and_json_path() {
  let node_li = [
    ExprNode::Text("abc"),
    ExprNode::Text("^a.c$"),
    binary(BinaryOp::RegexMatch, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text(r#"{"a":{"b":[1,2,3]},"name":"pg"}"#),
    ExprNode::Text("a"),
    call(FuncId::JsonbGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    r#"{"b":[1,2,3]}"#
  );

  let node_li = [
    ExprNode::Text(r#"{"a":{"b":[1,2,3]},"name":"pg"}"#),
    ExprNode::Text("a,b,1"),
    call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "2"
  );

  let node_li = [
    ExprNode::Text(r#"{"a":1,"b":2}"#),
    ExprNode::Text(r#"{"a":1}"#),
    call(FuncId::JsonbContains, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text(r#"{"a":1,"b":2}"#),
    ExprNode::Text("b"),
    call(FuncId::JsonbExists, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let node_li = [
    ExprNode::Text("[1,2,3]"),
    call(FuncId::JsonbArrayLength, &[ExprId(0)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0)], ExprId(1)).unwrap().as_datum(),
    Datum::Int4(3)
  );
}

#[test]
fn json_path_preserves_quoted_empty_key() {
  let doc = r#"{"":1,"a":{"":2}}"#;
  for (path, expected) in [(r#"{""}"#, "1"), (r#"{a,""}"#, "2")] {
    let node_li = [
      ExprNode::Text(doc),
      ExprNode::Text(path),
      call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
    ];
    assert_eq!(
      text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
      expected,
      "{path}"
    );
  }

  for (doc, path) in [(r#"{"a":1}"#, r#"{""}"#), (r#"{"a":{"":1}}"#, r#"{a,""}"#)] {
    let node_li = [
      ExprNode::Text(doc),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Jsonb,
        type_mod: -1,
      },
      ExprNode::Text(path),
      ExprNode::Text("9"),
      ExprNode::Cast {
        arg: ExprId(3),
        to: SqlType::Jsonb,
        type_mod: -1,
      },
      call(FuncId::JsonbSet, &[ExprId(1), ExprId(2), ExprId(4)]),
    ];
    let arg_li = [ExprId(1), ExprId(2), ExprId(4)];
    let updated = eval(&node_li, &arg_li, ExprId(5)).unwrap();
    let query = [
      ExprNode::Column(0),
      ExprNode::Text(path),
      call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
    ];
    let value = eval_with_col(
      &query,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[updated.as_datum()],
    )
    .unwrap();
    assert_eq!(text_of(&value), "9", "{doc} {path}");
  }
}

#[test]
fn uuid_and_time_builtin() {
  for (id, version) in [(FuncId::UuidV4, 4), (FuncId::UuidV7, 7)] {
    let node_li = [call(id, &[])];
    match eval(&node_li, &[], ExprId(0)).unwrap().as_datum() {
      Datum::Uuid(value) => assert_eq!(value.get_version_num(), version),
      other => panic!("expected uuid, got {other:?}"),
    }
  }

  let node_li = [
    call(FuncId::Now, &[]),
    ExprNode::Text("day"),
    call(FuncId::DateTrunc, &[ExprId(1), ExprId(0)]),
  ];
  assert!(matches!(
    eval(&node_li, &[ExprId(1), ExprId(0)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Timestamp(_)
  ));

  let node_li = [
    call(FuncId::Now, &[]),
    ExprNode::Text("epoch"),
    call(FuncId::Extract, &[ExprId(1), ExprId(0)]),
  ];
  assert!(matches!(
    eval(&node_li, &[ExprId(1), ExprId(0)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Numeric(_)
  ));
}

#[test]
fn crc32_matches_the_reference_value() {
  let node_li = [
    ExprNode::Text("123456789"),
    call(FuncId::Crc32, &[ExprId(0)]),
  ];
  match eval(&node_li, &[ExprId(0)], ExprId(1)).unwrap().as_datum() {
    Datum::Int4(value) => assert_eq!(value as u32, 0xCBF4_3926),
    other => panic!("expected int4, got {other:?}"),
  }
}

#[test]
fn column_slot_resolves_against_the_context() {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(10),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  let col_li = [Datum::Int4(5)];
  assert_eq!(
    eval_col_li(&node_li, ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Int4(15)
  );
}

#[test]
fn like_matches_the_whole_text_and_backtracks() {
  let case_li = [
    ("ab", "_", false),
    ("ab", "%a", false),
    ("abc", "a_", false),
    ("abc", "\\a", false),
    ("abab", "%a", false),
    ("ababa", "%a", true),
    ("a", "\\a", true),
    ("abc", "a_c", true),
    ("abc", "%", true),
  ];
  for (text, pattern, expected) in case_li {
    let node_li = [
      ExprNode::Text(text),
      ExprNode::Text(pattern),
      call(FuncId::Like, &[ExprId(0), ExprId(1)]),
    ];
    let value = eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2));
    let matched = value.map(|datum| match datum.as_datum() {
      Datum::Bool(flag) => flag,
      _ => false,
    });
    assert_eq!(
      matched.ok(),
      Some(expected),
      "text {text:?} pattern {pattern:?}"
    );
  }
}

#[test]
fn indexed_jsonb_and_packed_array_builtin() {
  use anydb_base::{JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlType};

  let doc =
    JsonbDoc::from_json_str(r#"{"a": {"b": [10, 20, "ok"]}, "k": "v", "num": 42}"#).unwrap();
  let needle = JsonbDoc::from_json_str(r#"{"num": 42.0}"#).unwrap();
  let col_li = [Datum::Jsonb(doc.as_ref()), Datum::Jsonb(needle.as_ref())];

  let path_txt = [
    ExprNode::Column(0),
    ExprNode::Text("a,b,-1"),
    call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&path_txt, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Text("ok")
  );

  let contains_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::JsonbContains, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&contains_node, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let exists_node = [
    ExprNode::Column(0),
    ExprNode::Text("k"),
    call(FuncId::JsonbExists, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&exists_node, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let arr_a = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[OwnedDatum::Int4(10), OwnedDatum::Null, OwnedDatum::Int4(30)],
  )
  .unwrap();
  let arr_b = SqlArray::from_i32_slice(&[30, 40]).unwrap();
  let arr_col_li = [Datum::Array(arr_a.as_ref()), Datum::Array(arr_b.as_ref())];

  let get_1 = [
    ExprNode::Column(0),
    ExprNode::Int4(3),
    call(FuncId::ArrayGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&get_1, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Int4(30)
  );

  let overlap = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayOverlap, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&overlap, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let concat_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayConcat, &[ExprId(0), ExprId(1)]),
  ];
  let expected_concat = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(40),
    ],
  )
  .unwrap();
  assert_eq!(
    eval_with_col(
      &concat_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &arr_col_li
    )
    .unwrap()
    .as_datum(),
    Datum::Array(expected_concat.as_ref())
  );

  let any_eq = [
    ExprNode::Int4(99),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&any_eq, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Null
  );

  let pos_null = [
    ExprNode::Column(0),
    ExprNode::Null,
    call(FuncId::ArrayPosition, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&pos_null, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Int4(2)
  );

  let small_a = SqlDecimal::small(12345, 2);
  let small_b = SqlDecimal::small(55, 2);
  let num_col_li = [Datum::Numeric(&small_a), Datum::Numeric(&small_b)];
  let num_add = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  match eval_col_li(&num_add, ExprId(2), &num_col_li)
    .unwrap()
    .as_datum()
  {
    Datum::Numeric(n) => assert_eq!(n.to_string(), "124.00"),
    other => panic!("expected numeric, got {other:?}"),
  }
}

#[test]
fn issue47_regression_jsonb_vector_and_array_edge() {
  // 1. JSONB `=` and `<` (`1 == 1.0`, `array < object`) + `#>` on empty path `'{}'`.
  let doc_int = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let doc_dec = JsonbDoc::from_json_str(r#"{"a":1.0}"#).unwrap();
  let doc_arr = JsonbDoc::from_json_str("[1]").unwrap();
  let jb_eq_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Eq, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval_col_li(
      &jb_eq_node,
      ExprId(2),
      &[
        Datum::Jsonb(doc_int.as_ref()),
        Datum::Jsonb(doc_dec.as_ref())
      ]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );
  let jb_lt_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Lt, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval_col_li(
      &jb_lt_node,
      ExprId(2),
      &[
        Datum::Jsonb(doc_arr.as_ref()),
        Datum::Jsonb(doc_int.as_ref())
      ]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );
  let path_node = [
    ExprNode::Column(0),
    ExprNode::Text("{}"),
    call(FuncId::JsonbPathGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &path_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Jsonb(doc_int.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Jsonb(doc_int.as_ref())
  );

  // 2. `vector[]` construction, subscript, and structural equality.
  let v1 = [1.5_f32, 2.5_f32];
  let v2 = [3.5_f32, 4.5_f32];
  let varr = SqlArray::from_owned_slice(
    SqlType::Vector,
    &[
      OwnedDatum::Vector(v1.to_vec()),
      OwnedDatum::Vector(v2.to_vec()),
    ],
  )
  .unwrap();
  let sub_node = [
    ExprNode::Column(0),
    ExprNode::Int4(2),
    call(FuncId::ArrayGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &sub_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(varr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Vector(&v2)
  );

  // 3. Cross-width integer `int4 = ANY(int8[])` and PG `NaN = ANY(float8[])`.
  let i8_arr =
    SqlArray::from_owned_slice(SqlType::Int8, &[OwnedDatum::Int8(10), OwnedDatum::Int8(42)])
      .unwrap();
  let any_node = [
    ExprNode::Int4(42),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &any_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(i8_arr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );

  let nan_arr = SqlArray::from_owned_slice(
    SqlType::Float8,
    &[OwnedDatum::Float8(1.0), OwnedDatum::Float8(f64::NAN)],
  )
  .unwrap();
  let nan_any_node = [
    ExprNode::Float8(f64::NAN),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &nan_any_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(nan_arr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );

  // 4. `Text <-> Vector` cast and large `Numeric -> Uint128` (> `i128::MAX`).
  let cast_vec_node = [
    ExprNode::Text("[1.5, -0.0, 2.25]"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Vector,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval(&cast_vec_node, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Vector(&[1.5, 0.0, 2.25])
  );
  let cast_vec_txt = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Text,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval_col_li(&cast_vec_txt, ExprId(1), &[Datum::Vector(&[1.5, -2.5])])
      .unwrap()
      .as_datum(),
    Datum::Text("[1.5,-2.5]")
  );
  let big_u128_val = (i128::MAX as u128) + 12345;
  let big_num: anydb_base::SqlDecimal = big_u128_val.to_string().parse().unwrap();
  let cast_u128 = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Uint128,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval_col_li(&cast_u128, ExprId(1), &[Datum::Numeric(&big_num)])
      .unwrap()
      .as_datum(),
    Datum::Uint128(big_u128_val.into())
  );
}

#[test]
fn regex_dfa_fast_path_and_fancy_backtracking_fallback() {
  let dfa_col_li = [
    Datum::Text("hello 123 world 456"),
    Datum::Text(r"([a-z]+) ([0-9]+)"),
    Datum::Text(r"\1=#\2"),
    Datum::Text("g"),
  ];
  let like_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::RegexpLike, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&like_node, &[ExprId(0), ExprId(1)], ExprId(2), &dfa_col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let match_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::RegexpMatch, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    array_of(&eval_with_col(&match_node, &[ExprId(0), ExprId(1)], ExprId(2), &dfa_col_li).unwrap()),
    "{hello,123}"
  );

  let replace_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Column(2),
    ExprNode::Column(3),
    call(
      FuncId::RegexpReplace,
      &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
    ),
  ];
  assert_eq!(
    eval_with_col(
      &replace_node,
      &[ExprId(0), ExprId(1), ExprId(2), ExprId(3)],
      ExprId(4),
      &dfa_col_li,
    )
    .unwrap()
    .as_datum(),
    Datum::Text("hello=#123 world=#456")
  );

  let split_node = [
    ExprNode::Text("a,b,c"),
    ExprNode::Text(","),
    call(FuncId::RegexpSplitToArray, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    array_of(&eval(&split_node, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "{a,b,c}"
  );

  let op_match = [
    ExprNode::Text("AbC"),
    ExprNode::Text("^abc$"),
    binary(BinaryOp::RegexMatchInsensitive, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&op_match, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  // Backreferences & lookahead require fallback to `fancy_regex`.
  let lookahead = [
    ExprNode::Text("foo1 bar2 foo3"),
    ExprNode::Text(r"foo(?=3)"),
    call(FuncId::RegexpLike, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&lookahead, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let backref = [
    ExprNode::Text("abba"),
    ExprNode::Text(r"(.)(.)\2\1"),
    binary(BinaryOp::RegexMatch, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&backref, &[], ExprId(2)).unwrap().as_datum(),
    Datum::Bool(true)
  );

  let date_fmt = [
    ExprNode::Text("2026-03-14 09:05:07"),
    ExprNode::Text("%Y-%m-%d %H:%i:%s"),
    call(FuncId::DateFormat, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&date_fmt, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Text("2026-03-14 09:05:07")
  );

  // `substring(string FROM pattern)` returns the first capture group when
  // present, the whole match without capture groups, and NULL on miss.
  let sub_group = [
    ExprNode::Text("fillfactor=80,autovacuum_enabled=true"),
    ExprNode::Text("fillfactor=([0-9]*)"),
    call(FuncId::PgSubstringRegex, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&sub_group, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Text("80")
  );

  let sub_whole = [
    ExprNode::Text("foobar"),
    ExprNode::Text("o.b"),
    call(FuncId::PgSubstringRegex, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&sub_whole, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Text("oob")
  );

  let sub_miss = [
    ExprNode::Text("autovacuum_enabled=true"),
    ExprNode::Text("fillfactor=([0-9]*)"),
    call(FuncId::PgSubstringRegex, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&sub_miss, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Null
  );

  let sub_opt_group = [
    ExprNode::Text("abc"),
    ExprNode::Text("(x)?abc"),
    call(FuncId::PgSubstringRegex, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&sub_opt_group, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Null
  );

  let sub_null = [
    ExprNode::Null,
    ExprNode::Text("([0-9]+)"),
    call(FuncId::PgSubstringRegex, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&sub_null, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Null
  );
}
