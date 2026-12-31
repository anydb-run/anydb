//! MariaDB `VECTOR` and JSON built-in semantics.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row};

/// Evaluates one built-in over text columns.
fn eval_text_fn(id: FuncId, text_li: &[&str]) -> Result<OwnedDatum> {
  let col_li: Vec<Datum<'_>> = text_li.iter().map(|text| Datum::Text(text)).collect();
  let ctx = EvalCtx::new(&col_li, &[]);
  let mut node_li = Vec::with_capacity(text_li.len() + 1);
  let mut arg_li = Vec::with_capacity(text_li.len());
  for index in 0..text_li.len() {
    node_li.push(ExprNode::Column(index as u32));
    arg_li.push(ExprId(index as u32));
  }
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..text_li.len() as u32,
  });
  let ir = ExprIr::new(&node_li, &arg_li);
  Ok(eval_row(&ir, ExprId(text_li.len() as u32), &ctx)?.into_owned())
}

#[test]
fn maria_db_vector_literals_accept_brackets_and_reject_bad_elements() -> Result<()> {
  let from_text = eval_text_fn(FuncId::VecFromText, &["[1, 2.5, -0]"])?;
  assert_eq!(from_text, OwnedDatum::Vector(vec![1.0, 2.5, 0.0]));
  let round = eval_text_fn(FuncId::VecFromText, &["(3,4)"])?;
  assert_eq!(round, OwnedDatum::Vector(vec![3.0, 4.0]));

  for bad in ["[NaN]", "[inf]", "[]", "()", "1,2"] {
    assert!(
      matches!(
        eval_text_fn(FuncId::VecFromText, &[bad]),
        Err(Error::Base(_) | Error::NumericOutOfRange("vector dimension"))
      ),
      "accepted {bad}"
    );
  }
  Ok(())
}

#[test]
fn maria_db_vector_builtins_resolve_and_evaluate() -> Result<()> {
  assert_eq!(
    FuncId::from_name("vec_distance_cosine"),
    Some(FuncId::VecDistanceCosine)
  );
  assert_eq!(
    FuncId::from_name("vec_distance_euclidean"),
    Some(FuncId::VecDistanceEuclidean)
  );
  assert_eq!(
    FuncId::from_name("vec_from_text"),
    Some(FuncId::VecFromText)
  );
  assert_eq!(FuncId::from_name("vec_to_text"), Some(FuncId::VecToText));

  let col_li = [Datum::Vector(&[3.0, 4.0])];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::VecToText,
      arg_li: 0..1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  let text = eval_row(&ir, ExprId(1), &ctx)?.into_owned();
  assert_eq!(text, OwnedDatum::Text("[3.0,4.0]".into()));

  let col_li = [Datum::Vector(&[1.0, -2.5])];
  let ctx = EvalCtx::new(&col_li, &[]);
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  let text = eval_row(&ir, ExprId(1), &ctx)?.into_owned();
  assert_eq!(text, OwnedDatum::Text("[1.0,-2.5]".into()));
  Ok(())
}

/// Evaluates one binary vector built-in over two vector columns.
fn eval_vector_fn(id: FuncId, left: &[f32], right: &[f32]) -> Result<OwnedDatum> {
  let col_li = [Datum::Vector(left), Datum::Vector(right)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall { id, arg_li: 0..2 },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  Ok(eval_row(&ir, ExprId(2), &ctx)?.into_owned())
}

#[test]
fn maria_db_vector_distances_handle_zero_norm_vectors() -> Result<()> {
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceCosine, &[1.0, 0.0], &[1.0, 0.0])?,
    OwnedDatum::Float8(0.0)
  );
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceCosine, &[0.0, 0.0], &[1.0, 0.0])?,
    OwnedDatum::Null
  );
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceCosine, &[1.0, 0.0], &[0.0, 0.0])?,
    OwnedDatum::Null
  );
  assert_eq!(
    eval_vector_fn(FuncId::VecDistanceEuclidean, &[0.0, 0.0], &[3.0, 4.0])?,
    OwnedDatum::Float8(5.0)
  );
  // PostgreSQL keeps the raw cosine result, including `NaN`.
  let OwnedDatum::Float8(pg_value) =
    eval_vector_fn(FuncId::VecCosineDistance, &[0.0, 0.0], &[1.0, 0.0])?
  else {
    panic!("expected a float result");
  };
  assert!(pg_value.is_nan());
  Ok(())
}

#[test]
fn json_helpers_validate_type_and_unquote() -> Result<()> {
  assert_eq!(
    eval_text_fn(FuncId::JsonValid, &[r#"{"a":1}"#])?,
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonValid, &["{"])?,
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &[r#"{"a":1}"#])?,
    OwnedDatum::Text("OBJECT".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &["[1,2]"])?,
    OwnedDatum::Text("ARRAY".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &["\"text\""])?,
    OwnedDatum::Text("STRING".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &["42"])?,
    OwnedDatum::Text("INTEGER".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &["-7"])?,
    OwnedDatum::Text("INTEGER".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &["1.5"])?,
    OwnedDatum::Text("DOUBLE".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonType, &["42.0"])?,
    OwnedDatum::Text("DOUBLE".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonUnquote, &["\"a\\nb\""])?,
    OwnedDatum::Text("a\nb".into())
  );
  assert_eq!(
    eval_text_fn(FuncId::JsonUnquote, &["42"])?,
    OwnedDatum::Text("42".into())
  );
  assert!(matches!(
    eval_text_fn(FuncId::JsonUnquote, &["{"]),
    Err(Error::Json("malformed document"))
  ));
  Ok(())
}
