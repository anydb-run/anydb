//! Oracle scalar built-ins: null handling, conversion, dates, strings, regex,
//! session context and full-text relevance.

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_expr::{EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row};

/// Evaluates one expression under the Oracle expression policy.
fn eval_expr(node_li: &[ExprNode], arg_li: &[ExprId], root: usize) -> Result<OwnedDatum> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]).with_policy(EvalPolicy::ORACLE);
  eval_row(&ir, ExprId(u32::try_from(root).unwrap_or(0)), &ctx).map(Datum::into_owned)
}

/// Evaluates one built-in with leaf literal arguments.
fn eval_args(id: FuncId, arg_li: &[ExprNode]) -> Result<OwnedDatum> {
  let mut node_li = arg_li.to_vec();
  let root = node_li.len();
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..u32::try_from(arg_li.len()).unwrap_or(0),
  });
  let arg_id_li: Vec<ExprId> = (0..arg_li.len())
    .map(|index| ExprId(u32::try_from(index).unwrap_or(0)))
    .collect();
  eval_expr(&node_li, &arg_id_li, root)
}

fn text_of(datum: &OwnedDatum) -> &str {
  datum.as_datum().as_text().expect("text result")
}

/// Builds `TO_CHAR(<date or timestamp>, format)` around one value node.
fn format_node(
  node_li: &mut Vec<ExprNode>,
  value: ExprId,
  format: &'static str,
  arg_id_li: &mut Vec<ExprId>,
) {
  let format_id = ExprId(u32::try_from(node_li.len()).unwrap_or(0));
  node_li.push(ExprNode::Text(format));
  let start = u32::try_from(arg_id_li.len()).unwrap_or(0);
  arg_id_li.push(value);
  arg_id_li.push(format_id);
  node_li.push(ExprNode::FuncCall {
    id: FuncId::OracleToChar,
    arg_li: start..start + 2,
  });
}

#[test]
fn null_condition_and_decode() {
  assert_eq!(
    eval_args(FuncId::Nvl, &[ExprNode::Null, ExprNode::Int4(7)]).unwrap(),
    OwnedDatum::Int4(7)
  );
  assert_eq!(
    eval_args(FuncId::Nvl, &[ExprNode::Int4(3), ExprNode::Int4(7)]).unwrap(),
    OwnedDatum::Int4(3)
  );
  assert_eq!(
    eval_args(
      FuncId::Nvl2,
      &[ExprNode::Null, ExprNode::Int4(1), ExprNode::Int4(2)]
    )
    .unwrap(),
    OwnedDatum::Int4(2)
  );
  assert_eq!(
    eval_args(
      FuncId::Nvl2,
      &[ExprNode::Int4(5), ExprNode::Int4(1), ExprNode::Int4(2)]
    )
    .unwrap(),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    eval_args(
      FuncId::Coalesce,
      &[ExprNode::Null, ExprNode::Null, ExprNode::Int4(9)]
    )
    .unwrap(),
    OwnedDatum::Int4(9)
  );
  // A NULL search value matches a NULL subject.
  assert_eq!(
    eval_args(
      FuncId::OracleDecode,
      &[
        ExprNode::Null,
        ExprNode::Null,
        ExprNode::Text("hit"),
        ExprNode::Text("miss"),
      ]
    )
    .unwrap(),
    OwnedDatum::Text("hit".into())
  );
  assert_eq!(
    eval_args(
      FuncId::OracleDecode,
      &[
        ExprNode::Int4(2),
        ExprNode::Int4(1),
        ExprNode::Text("one"),
        ExprNode::Int4(2),
        ExprNode::Text("two"),
        ExprNode::Text("other"),
      ]
    )
    .unwrap(),
    OwnedDatum::Text("two".into())
  );
  // PostgreSQL `decode(text, format)` stays a bytea conversion.
  assert_eq!(
    eval_args(
      FuncId::Decode,
      &[ExprNode::Text("AB"), ExprNode::Text("hex")]
    )
    .unwrap(),
    OwnedDatum::Bytea(vec![0xAB].into())
  );
}

#[test]
fn conversion_and_date_arithmetic() {
  assert_eq!(
    eval_args(
      FuncId::OracleToDate,
      &[ExprNode::Text("2024-01-15"), ExprNode::Text("YYYY-MM-DD")]
    )
    .unwrap(),
    OwnedDatum::Date(19_737)
  );

  let stamp = eval_args(
    FuncId::OracleToTimestamp,
    &[
      ExprNode::Text("2024-01-15 13:45:30"),
      ExprNode::Text("YYYY-MM-DD HH24:MI:SS"),
    ],
  )
  .unwrap();
  let OwnedDatum::Timestamp(stamp) = stamp else {
    panic!("expected a timestamp");
  };
  assert_eq!(stamp.to_string(), "2024-01-15T13:45:30Z");

  // `ADD_MONTHS` clamps to the end of the target month.
  for (source, expected) in [("2024-01-31", "2024-02-29"), ("2024-02-29", "2024-03-31")] {
    let mut node_li = vec![
      ExprNode::Text(source),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Date,
        type_mod: -1,
      },
      ExprNode::Int4(1),
      ExprNode::FuncCall {
        id: FuncId::AddMonths,
        arg_li: 0..2,
      },
    ];
    let mut arg_id_li = vec![ExprId(1), ExprId(2)];
    let added = ExprId(3);
    format_node(&mut node_li, added, "YYYY-MM-DD", &mut arg_id_li);
    let root = node_li.len() - 1;
    assert_eq!(
      text_of(&eval_expr(&node_li, &arg_id_li, root).unwrap()),
      expected,
      "{source}"
    );
  }

  let node_li = [
    ExprNode::Text("2024-03-15"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Date,
      type_mod: -1,
    },
    ExprNode::Text("2024-01-15"),
    ExprNode::Cast {
      arg: ExprId(2),
      to: SqlType::Date,
      type_mod: -1,
    },
    ExprNode::FuncCall {
      id: FuncId::MonthsBetween,
      arg_li: 0..2,
    },
  ];
  let arg_id_li = [ExprId(1), ExprId(3)];
  assert_eq!(
    eval_expr(&node_li, &arg_id_li, 4).unwrap(),
    OwnedDatum::Float8(2.0)
  );

  // `TRUNC` keeps the requested calendar granularity.
  for (field, expected) in [
    ("MM", "2024-05-01"),
    ("YYYY", "2024-01-01"),
    ("HH24", "2024-05-17"),
    ("IW", "2024-05-13"),
  ] {
    let mut node_li = vec![
      ExprNode::Text("2024-05-17 13:45:30"),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Timestamp,
        type_mod: -1,
      },
      ExprNode::Text(field),
      ExprNode::FuncCall {
        id: FuncId::OracleTrunc,
        arg_li: 0..2,
      },
    ];
    let mut arg_id_li = vec![ExprId(1), ExprId(2)];
    let truncated = ExprId(3);
    format_node(&mut node_li, truncated, "YYYY-MM-DD", &mut arg_id_li);
    let root = node_li.len() - 1;
    assert_eq!(
      text_of(&eval_expr(&node_li, &arg_id_li, root).unwrap()),
      expected,
      "{field}"
    );
  }
}

#[test]
fn number_formatting_and_parsing() {
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleToChar,
        &[ExprNode::Float8(1234.5), ExprNode::Text("9,999.99")],
      )
      .unwrap()
    ),
    " 1,234.50"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleToChar,
        &[ExprNode::Int4(42), ExprNode::Text("FM999")],
      )
      .unwrap()
    ),
    "42"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleToChar,
        &[ExprNode::Int4(-7), ExprNode::Text("MI99")],
      )
      .unwrap()
    ),
    " 7-"
  );
  let number = eval_args(
    FuncId::OracleToNumber,
    &[ExprNode::Text("1,234.50"), ExprNode::Text("9,999.99")],
  )
  .unwrap();
  let Datum::Numeric(value) = number.as_datum() else {
    panic!("expected numeric");
  };
  assert_eq!(value.to_f64_lossy(), Some(1234.5));
}

#[test]
fn date_templates_render_the_standard_fields() {
  let node_li = [
    ExprNode::Text("2024-01-15"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Date,
      type_mod: -1,
    },
    ExprNode::Text("YYYY/MM/DD"),
    ExprNode::FuncCall {
      id: FuncId::OracleToChar,
      arg_li: 0..2,
    },
  ];
  let arg_id_li = [ExprId(1), ExprId(2)];
  assert_eq!(
    text_of(&eval_expr(&node_li, &arg_id_li, 3).unwrap()),
    "2024/01/15"
  );

  let node_li = [
    ExprNode::Text("2024-01-15"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Date,
      type_mod: -1,
    },
    ExprNode::Text("MON DD, YYYY"),
    ExprNode::FuncCall {
      id: FuncId::OracleToChar,
      arg_li: 0..2,
    },
  ];
  let arg_id_li = [ExprId(1), ExprId(2)];
  assert_eq!(
    text_of(&eval_expr(&node_li, &arg_id_li, 3).unwrap()),
    "JAN 15, 2024"
  );

  for (format, expected) in [
    ("YYYY-MM-DD HH12:MI:SS AM", "2024-01-15 01:45:30 PM"),
    ("HH24:MI:SS.FF3 TZH:TZM", "13:45:30.000 00:00"),
    ("DAY, DD MON YYYY", "MONDAY   , 15 JAN 2024"),
  ] {
    let node_li = [
      ExprNode::Text("2024-01-15 13:45:30"),
      ExprNode::Cast {
        arg: ExprId(0),
        to: SqlType::Timestamp,
        type_mod: -1,
      },
      ExprNode::Text(format),
      ExprNode::FuncCall {
        id: FuncId::OracleToChar,
        arg_li: 0..2,
      },
    ];
    let arg_id_li = [ExprId(1), ExprId(2)];
    assert_eq!(
      text_of(&eval_expr(&node_li, &arg_id_li, 3).unwrap()),
      expected,
      "{format}"
    );
  }
}

#[test]
fn instr_and_substr_are_one_based_with_negative_offsets() {
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[ExprNode::Text("abcabc"), ExprNode::Text("b")]
    )
    .unwrap(),
    OwnedDatum::Int4(2)
  );
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("abcabc"),
        ExprNode::Text("b"),
        ExprNode::Int4(-1),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(5)
  );
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("abcabc"),
        ExprNode::Text("b"),
        ExprNode::Int4(1),
        ExprNode::Int4(2),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(5)
  );
  assert_eq!(
    eval_args(
      FuncId::Instr,
      &[
        ExprNode::Text("abc"),
        ExprNode::Text("b"),
        ExprNode::Int4(1),
        ExprNode::Int4(0),
      ],
    )
    .unwrap(),
    OwnedDatum::Int4(0)
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleSubstr,
        &[
          ExprNode::Text("abcdef"),
          ExprNode::Int4(2),
          ExprNode::Int4(3)
        ],
      )
      .unwrap()
    ),
    "bcd"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleSubstr,
        &[
          ExprNode::Text("abcdef"),
          ExprNode::Int4(-2),
          ExprNode::Int4(1)
        ],
      )
      .unwrap()
    ),
    "e"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleSubstr,
        &[
          ExprNode::Text("abcdef"),
          ExprNode::Int4(0),
          ExprNode::Int4(3)
        ],
      )
      .unwrap()
    ),
    "abc"
  );
  assert_eq!(
    eval_args(
      FuncId::OracleSubstr,
      &[
        ExprNode::Text("abcdef"),
        ExprNode::Int4(2),
        ExprNode::Int4(0)
      ],
    )
    .unwrap(),
    OwnedDatum::Null
  );
}

#[test]
fn regexp_helpers_use_oracle_flags() {
  assert_eq!(
    eval_args(
      FuncId::OracleRegexpLike,
      &[
        ExprNode::Text("Abc"),
        ExprNode::Text("^a"),
        ExprNode::Text("i"),
      ],
    )
    .unwrap(),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval_args(
      FuncId::OracleRegexpLike,
      &[
        ExprNode::Text("Abc"),
        ExprNode::Text("^a"),
        ExprNode::Text("c"),
      ],
    )
    .unwrap(),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::RegexpSubstr,
        &[
          ExprNode::Text("a1b22"),
          ExprNode::Text("[0-9]+"),
          ExprNode::Int4(1),
          ExprNode::Int4(2),
        ],
      )
      .unwrap()
    ),
    "22"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("a1b2"),
          ExprNode::Text("[0-9]"),
          ExprNode::Text("#"),
        ],
      )
      .unwrap()
    ),
    "a#b#"
  );
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::OracleRegexpReplace,
        &[
          ExprNode::Text("a1b2"),
          ExprNode::Text("[0-9]"),
          ExprNode::Text("#"),
          ExprNode::Int4(1),
          ExprNode::Int4(1),
        ],
      )
      .unwrap()
    ),
    "a#b2"
  );
}

#[test]
fn session_and_text_containment() {
  assert_eq!(text_of(&eval_args(FuncId::User, &[]).unwrap()), "ANYDB");
  assert_eq!(eval_args(FuncId::Uid, &[]).unwrap(), OwnedDatum::Int4(1));
  assert_eq!(
    text_of(
      &eval_args(
        FuncId::SysContext,
        &[ExprNode::Text("USERENV"), ExprNode::Text("CURRENT_USER")],
      )
      .unwrap()
    ),
    "ANYDB"
  );
  assert_eq!(
    eval_args(
      FuncId::SysContext,
      &[ExprNode::Text("USERENV"), ExprNode::Text("UNKNOWN")],
    )
    .unwrap(),
    OwnedDatum::Null
  );

  let doc = ExprNode::Text("the quick brown fox jumps over the lazy dog");
  let case_li = [
    ("quick AND fox", true),
    ("zebra", false),
    ("\"brown fox\"", true),
    ("qui%", true),
    ("NEAR((quick, fox))", true),
    ("ABOUT(quick fox)", true),
    ("fox NOT zebra", true),
  ];
  for (query, matched) in case_li {
    let score = eval_args(FuncId::Contains, &[doc.clone(), ExprNode::Text(query)]).unwrap();
    let OwnedDatum::Int4(score) = score else {
      panic!("CONTAINS must return an integer");
    };
    assert_eq!(score > 0, matched, "{query}");
    assert!((0..=100).contains(&score), "{query}");
  }
}

#[test]
fn numeric_formats_keep_arbitrary_precision_and_reject_garbage() {
  // A 40-digit value must render every integer digit instead of collapsing
  // through `f64`.
  let node_li = [
    ExprNode::Text("123456789012345678901234567890123456789.5"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Numeric,
      type_mod: -1,
    },
    ExprNode::Text("FM99999999999999999999999999999999999999999.0"),
    ExprNode::FuncCall {
      id: FuncId::OracleToChar,
      arg_li: 0..2,
    },
  ];
  let arg_id_li = [ExprId(1), ExprId(2)];
  assert_eq!(
    text_of(&eval_expr(&node_li, &arg_id_li, 3).unwrap()),
    "123456789012345678901234567890123456789.5"
  );

  // Characters the mask cannot explain are rejected, not silently dropped.
  assert!(
    eval_args(
      FuncId::OracleToNumber,
      &[ExprNode::Text("12x34"), ExprNode::Text("9999")],
    )
    .is_err()
  );
  assert!(eval_args(FuncId::OracleToNumber, &[ExprNode::Text("12..34")]).is_err());
}
