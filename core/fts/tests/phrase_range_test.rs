//! Bounded-distance phrase range construction and matching.

use anydb_fts_core::{TsQuery, TsVector};

const ERROR_VECTOR: &str = "valid tsvector";

fn vector() -> TsVector {
  TsVector::parse("'alpha':1 'beta':3 'gamma':10").expect(ERROR_VECTOR)
}

#[test]
fn ordered_range_checks_the_gap() {
  let vec = vector();
  assert!(TsQuery::lexeme("alpha").matches(&vec));
  assert!(TsQuery::lexeme("beta").matches(&vec));
  let within = TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 2, true);
  assert!(within.matches(&vec));
  let too_narrow =
    TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 1, true);
  assert!(!too_narrow.matches(&vec));
  let reversed = TsQuery::phrase_range(TsQuery::lexeme("beta"), TsQuery::lexeme("alpha"), 2, true);
  assert!(!reversed.matches(&vec));
}

#[test]
fn unordered_range_accepts_either_direction() {
  let vec = vector();
  let unordered =
    TsQuery::phrase_range(TsQuery::lexeme("beta"), TsQuery::lexeme("alpha"), 2, false);
  assert!(unordered.matches(&vec));
  let far = TsQuery::phrase_range(TsQuery::lexeme("gamma"), TsQuery::lexeme("alpha"), 8, false);
  assert!(!far.matches(&vec));
}

#[test]
fn range_requires_recheck_and_displays_its_bound() {
  let query = TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 3, true);
  assert!(query.needs_recheck());
  assert_eq!(query.to_string(), "('alpha' <3> 'beta')");
  let unordered =
    TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 4, false);
  assert_eq!(unordered.to_string(), "('alpha' <~4> 'beta')");
  assert!(query.check_budget().is_ok());
}

#[test]
fn range_composes_with_boolean_and_weighted_operands() {
  let vec = TsVector::parse("'alpha':1B 'beta':3 'gamma':10").expect(ERROR_VECTOR);
  let inner = TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 2, true);
  let weighted = TsQuery::And(vec![
    TsQuery::parse("alpha:B").expect("weighted"),
    TsQuery::lexeme("gamma"),
  ]);
  assert!(inner.matches(&vec));
  assert!(weighted.matches(&vec));
  let combined = TsQuery::and_li(vec![inner, TsQuery::lexeme("gamma")]);
  assert!(combined.matches(&vec));
  assert!(
    TsQuery::parse("alpha <-> beta")
      .expect("phrase")
      .matches(&TsVector::parse("'alpha':1 'beta':2").expect(ERROR_VECTOR))
  );
}

#[test]
fn phrase_range_uses_span_bounds_without_double_counting_width() {
  let phrase = TsQuery::lexeme("alpha")
    .followed_by(TsQuery::lexeme("beta"), 1)
    .followed_by(TsQuery::lexeme("gamma"), 1);
  let dense = TsVector::parse("'alpha':1 'beta':2 'gamma':3 'delta':4").expect(ERROR_VECTOR);
  let ordered = TsQuery::phrase_range(phrase.clone(), TsQuery::lexeme("delta"), 1, true);
  assert!(ordered.matches(&dense));
  let too_narrow = TsQuery::phrase_range(phrase.clone(), TsQuery::lexeme("delta"), 0, true);
  assert!(!too_narrow.matches(&dense));

  let sparse = TsVector::parse("'alpha':1 'beta':2 'gamma':3 'delta':7").expect(ERROR_VECTOR);
  let unordered = TsQuery::phrase_range(TsQuery::lexeme("delta"), phrase.clone(), 2, false);
  assert!(!unordered.matches(&sparse));
  let reachable = TsQuery::phrase_range(TsQuery::lexeme("delta"), phrase, 4, false);
  assert!(reachable.matches(&sparse));
}
