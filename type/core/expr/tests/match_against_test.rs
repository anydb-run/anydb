//! MariaDB `MATCH AGAINST` relevance through the shared full-text kernel.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row};

/// Wire mode names the MariaDB parser passes to `MATCH ... AGAINST`.
const MODE_NATURAL: &str = "natural";
const MODE_BOOLEAN: &str = "boolean";
const MODE_EXPANSION: &str = "natural_expansion";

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
fn boolean_mode_propagates_group_modifiers() -> Result<()> {
  assert!(score("pear apple", "+pear +(apple banana)", MODE_BOOLEAN)? > 0.0);
  assert!(score("pear banana", "+pear +(apple banana)", MODE_BOOLEAN)? > 0.0);
  assert_eq!(
    score("pear kiwi", "+pear +(apple banana)", MODE_BOOLEAN)?,
    0.0
  );
  assert_eq!(score("apple pie", "-(apple banana)", MODE_BOOLEAN)?, 0.0);
  assert_eq!(score("banana bread", "-(apple banana)", MODE_BOOLEAN)?, 0.0);
  assert!(score("pear pie", "pear -(apple banana)", MODE_BOOLEAN)? > 0.0);
  assert_eq!(
    score("pear apple", "pear -(apple banana)", MODE_BOOLEAN)?,
    0.0
  );
  Ok(())
}

#[test]
fn boolean_mode_keeps_prefixes_after_stripping_punctuation() -> Result<()> {
  assert!(score("running fox", "run*,", MODE_BOOLEAN)? > 0.0);
  assert_eq!(score("walking fox", "run*,", MODE_BOOLEAN)?, 0.0);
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
fn natural_language_mode_scores_any_matching_token() -> Result<()> {
  let one_token = score("quick turtle", "quick fox", MODE_NATURAL)?;
  assert!(one_token > 0.0);
  let both_tokens = score("quick fox", "quick fox", MODE_NATURAL)?;
  assert!(
    both_tokens > one_token,
    "{both_tokens} should outrank {one_token}"
  );
  Ok(())
}

#[test]
fn empty_query_and_unknown_mode_are_handled() -> Result<()> {
  assert_eq!(score("anything", "", MODE_NATURAL)?, 0.0);
  assert_eq!(score("anything", "", MODE_BOOLEAN)?, 0.0);
  assert!(matches!(
    score("anything", "x", "bogus"),
    Err(Error::InvalidArgument("unknown MATCH AGAINST mode"))
  ));
  Ok(())
}

#[test]
fn boolean_term_budget_overflow_is_reported() {
  // One punctuation-joined run reaches `plainto_tsquery` as a single boolean
  // term; more tokens than the shared node budget must surface as an error
  // instead of becoming an empty operand.
  let query = "database.".repeat(3_000);
  assert!(matches!(
    score("text", &query, MODE_BOOLEAN),
    Err(Error::Ts(_))
  ));
}

#[test]
fn gv6_69_natural_and_boolean_enforce_budget_and_linear_or() -> Result<()> {
  const ALPHA: &[u8] = b"abcdefghijklmnopqrstuvwxyz";
  const LEAD: &[u8] = b"qxz";
  let word = |i: usize| {
    String::from_utf8(vec![
      LEAD[(i / 676) % 3],
      ALPHA[(i / 26) % 26],
      ALPHA[i % 26],
    ])
    .expect("ascii")
  };
  let two_thousand: String = (0..2_000).map(word).collect::<Vec<_>>().join(" ");
  assert!(two_thousand.len() < 10_000);
  let last = word(1_999);
  assert!(score(&last, &two_thousand, MODE_NATURAL)? > 0.0);

  let over_nodes: String = (0..2_050)
    .map(|i| format!("w{i}"))
    .collect::<Vec<_>>()
    .join(" ");
  assert!(matches!(
    score("t0", &over_nodes, MODE_NATURAL),
    Err(Error::Ts(_))
  ));
  assert!(matches!(
    score("t0", &over_nodes, MODE_BOOLEAN),
    Err(Error::Ts(_))
  ));

  let over_bytes = " ".repeat(70_000);
  assert!(matches!(
    score("t0", &over_bytes, MODE_NATURAL),
    Err(Error::Ts(_))
  ));
  assert!(matches!(
    score("t0", &over_bytes, MODE_BOOLEAN),
    Err(Error::Ts(_))
  ));
  Ok(())
}
