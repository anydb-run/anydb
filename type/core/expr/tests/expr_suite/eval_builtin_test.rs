//! Single-row evaluation: casts, JSON, arrays, regex and formatting built-ins.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use anydb_spi_type::SqlType;

use crate::{
  shared::text_of,
  support::{binary, call_args as call, eval},
};

mod regex;
mod structured;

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
  assert!(matches!(
    eval(&node_li, &[ExprId(0)], ExprId(1)),
    Err(Error::NumericInvalid("null character not permitted"))
  ));
}

#[test]
fn json_negative_array_index_counts_from_the_end() {
  let node_li = [
    ExprNode::Text("[1,2,3]"),
    ExprNode::Int4(-1),
    call(FuncId::JsonbGetIndexText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    text_of(&eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).unwrap()),
    "3"
  );
  let node_li = [
    ExprNode::Text("[1,2,3]"),
    ExprNode::Text("-1"),
    call(FuncId::JsonbGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
      .unwrap()
      .as_datum(),
    Datum::Null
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
fn like_insensitive_matches_ascii_unicode_and_alphabetic_escape() {
  let case_li = [
    ("Hello_World", "hello\\_w%d", None, Some(true)),
    ("HelloXWorld", "hello\\_w%d", None, Some(false)),
    ("Straße", "STRASSE", None, Some(true)),
    ("ẞ", "ss", None, Some(true)),
    ("%b", "a%B", Some("A"), Some(true)),
    ("xb", "a%B", Some("A"), Some(false)),
    ("ab", "ab\\", None, None),
  ];
  for (text, pattern, escape, expected) in case_li {
    let matched = match escape {
      None => {
        let node_li = [
          ExprNode::Text(text),
          ExprNode::Text(pattern),
          call(FuncId::LikeInsensitive, &[ExprId(0), ExprId(1)]),
        ];
        eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2)).map(|datum| match datum.as_datum() {
          Datum::Bool(flag) => flag,
          _ => false,
        })
      }
      Some(esc) => {
        let node_li = [
          ExprNode::Text(text),
          ExprNode::Text(pattern),
          ExprNode::Text(esc),
          call(FuncId::LikeInsensitive, &[ExprId(0), ExprId(1), ExprId(2)]),
        ];
        eval(&node_li, &[ExprId(0), ExprId(1), ExprId(2)], ExprId(3)).map(|datum| {
          match datum.as_datum() {
            Datum::Bool(flag) => flag,
            _ => false,
          }
        })
      }
    };
    assert_eq!(
      matched.ok(),
      expected,
      "text {text:?} pattern {pattern:?} escape {escape:?}"
    );
  }
}
