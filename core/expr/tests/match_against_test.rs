//! MariaDB `MATCH AGAINST` relevance through the shared full-text kernel.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{
  EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row,
  mariadb::fts::{MODE_BOOLEAN, MODE_EXPANSION, MODE_NATURAL},
};

/// Evaluates one `match_against(document, query, mode)` call.
fn score(document: &str, query: &str, mode: &str) -> Result<f64> {
  let col_li = [Datum::Text(document), Datum::Text(query), Datum::Text(mode)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Column(2),
    ExprNode::FuncCall {
      id: FuncId::MatchAgainst,
      arg_li: 0..3,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1), ExprId(2)]);
  match eval_row(&ir, ExprId(3), &ctx)?.into_owned() {
    OwnedDatum::Float8(value) => Ok(value),
    other => panic!("expected a relevance score, got {other:?}"),
  }
}

#[test]
fn match_against_name_resolves_to_the_builtin() {
  assert_eq!(
    FuncId::from_name("match_against"),
    Some(FuncId::MatchAgainst)
  );
}

#[test]
fn boolean_mode_honours_required_excluded_and_optional_terms() -> Result<()> {
  assert!(score("apple pie with cinnamon", "+apple -macintosh", MODE_BOOLEAN)? > 0.0);
  assert_eq!(
    score("apple macintosh", "+apple -macintosh", MODE_BOOLEAN)?,
    0.0
  );
  assert_eq!(score("banana bread", "+apple", MODE_BOOLEAN)?, 0.0);
  assert!(score("banana bread", "apple banana", MODE_BOOLEAN)? > 0.0);
  assert_eq!(score("plain bread", "apple banana", MODE_BOOLEAN)?, 0.0);
  Ok(())
}

#[test]
fn boolean_mode_supports_phrases_and_prefixes() -> Result<()> {
  assert!(score("the quick brown fox", "\"quick brown\"", MODE_BOOLEAN)? > 0.0);
  assert_eq!(
    score("the brown quick fox", "\"quick brown\"", MODE_BOOLEAN)?,
    0.0
  );
  assert!(score("apple pie", "appl*", MODE_BOOLEAN)? > 0.0);
  assert_eq!(score("orange pie", "appl*", MODE_BOOLEAN)?, 0.0);
  Ok(())
}

#[test]
fn natural_language_mode_matches_plain_query_terms() -> Result<()> {
  assert!(score("the quick brown fox", "quick fox", MODE_NATURAL)? > 0.0);
  assert_eq!(score("slow turtle", "quick fox", MODE_NATURAL)?, 0.0);
  assert!(score("quick response", "quick", MODE_EXPANSION)? > 0.0);
  Ok(())
}

#[test]
fn empty_query_and_unknown_mode_are_handled() -> Result<()> {
  assert_eq!(score("anything", "", MODE_NATURAL)?, 0.0);
  assert_eq!(score("anything", "", MODE_BOOLEAN)?, 0.0);
  assert!(score("anything", "x", "bogus").is_err());
  Ok(())
}
