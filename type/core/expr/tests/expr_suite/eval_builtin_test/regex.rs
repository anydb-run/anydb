//! Regular expression DFA fast path, fancy fallback and substring matching.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};

use super::eval_with_col;
use crate::support::{binary, call_args as call, eval};

fn array_of(datum: &OwnedDatum) -> String {
  let OwnedDatum::Array(arr) = datum else {
    panic!("array result expected")
  };
  let mut out = Vec::new();
  arr.as_ref().write_pg_text(&mut out);
  String::from_utf8(out).expect("array text is utf-8")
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
