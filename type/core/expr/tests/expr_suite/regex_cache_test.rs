//! Compiled regular expression cache reuse, flag variants and eviction.

use core::cell::RefCell;

use anydb_base::Datum;
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, RegexStore, Result, eval_row};

/// Distinct patterns beyond the default capacity, forcing eviction.
const EVICT_PATTERN_CNT: usize = 600;

/// Evaluates `regexp_like(source, pattern, flag)` through a shared store.
fn regexp_like(
  source: &str,
  pattern: &str,
  flag: &str,
  cache: &RefCell<RegexStore>,
) -> Result<bool> {
  let node_li = [
    ExprNode::Param(0),
    ExprNode::Param(1),
    ExprNode::Param(2),
    ExprNode::FuncCall {
      id: FuncId::RegexpLike,
      arg_li: 0..3,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let param_li = [Datum::Text(source), Datum::Text(pattern), Datum::Text(flag)];
  let ctx = EvalCtx::with_regex(&[], &param_li, cache);
  match eval_row(&ir, ExprId(3), &ctx)? {
    Datum::Bool(hit) => Ok(hit),
    _ => Err(Error::InvalidArgument("regexp_like must return bool")),
  }
}

#[test]
fn repeated_multi_flag_match_reuses_one_store() -> Result<()> {
  let cache = RefCell::new(RegexStore::default());
  let case_li = [
    ("i", "ABC", "abc", true),
    ("", "ABC", "abc", false),
    ("m", "x\nabc", "^abc", true),
    ("", "x\nabc", "^abc", false),
    ("s", "a\nb", "a.b", true),
    ("", "a\nb", "a.b", false),
    ("x", "abc", "a b c", true),
    ("", "abc", "a b c", false),
    ("gi", "ABC", "abc", true),
  ];
  // Every pass reuses the same pattern/mask slots, so compilation stays hot.
  for _ in 0..2 {
    for (flag, source, pattern, expected) in case_li {
      assert_eq!(
        regexp_like(source, pattern, flag, &cache)?,
        expected,
        "pattern {pattern} with flag {flag}"
      );
    }
  }
  Ok(())
}

#[test]
fn combined_flag_replace_globally_and_reject_unknown_flag() -> Result<()> {
  let node_li = [
    ExprNode::Text("aAaA"),
    ExprNode::Text("a"),
    ExprNode::Text("b"),
    ExprNode::Text("gi"),
    ExprNode::FuncCall {
      id: FuncId::RegexpReplace,
      arg_li: 0..4,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1), ExprId(2), ExprId(3)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  assert_eq!(eval_row(&ir, ExprId(4), &ctx)?, Datum::Text("bbbb"));

  let bad_li = [
    ExprNode::Text("a"),
    ExprNode::Text("a"),
    ExprNode::Text("b"),
    ExprNode::Text("z"),
    ExprNode::FuncCall {
      id: FuncId::RegexpReplace,
      arg_li: 0..4,
    },
  ];
  let ir = ExprIr::new(&bad_li, &arg_li);
  assert!(matches!(
    eval_row(&ir, ExprId(4), &ctx),
    Err(Error::InvalidArgument(_))
  ));
  Ok(())
}

#[test]
fn reclaim_halves_the_store_and_keeps_matching() -> Result<()> {
  let cache = RefCell::new(RegexStore::default());
  for index in 0..EVICT_PATTERN_CNT {
    let pattern = format!("q{index}");
    assert!(regexp_like(&pattern, &pattern, "", &cache)?, "{pattern}");
  }
  let before = cache.borrow().slot_cnt();
  assert!(before > 0);
  cache.borrow_mut().reclaim();
  assert!(cache.borrow().slot_cnt() <= before / 2 + 1);
  // Recompiling after reclaim still produces the same answer.
  let pattern = "q7";
  assert!(regexp_like(pattern, pattern, "", &cache)?);
  Ok(())
}

#[test]
fn distinct_pattern_beyond_capacity_evicts_and_recompiles() -> Result<()> {
  let cache = RefCell::new(RegexStore::default());
  for index in 0..EVICT_PATTERN_CNT {
    let pattern = format!("p{index}");
    assert!(regexp_like(&pattern, &pattern, "", &cache)?, "{pattern}");
  }
  // The earliest patterns fell out of the cache; recompiling them must still
  // produce the same match instead of failing or returning a stale result.
  for index in 0..2 {
    let pattern = format!("p{index}");
    assert!(regexp_like(&pattern, &pattern, "", &cache)?, "{pattern}");
  }
  Ok(())
}

#[test]
fn more_than_two_flag_variants_update_in_place_on_same_pattern() -> Result<()> {
  let cache = RefCell::new(RegexStore::default());
  let pattern = "^a.b$";
  for (flag, text, expected) in [
    ("", "a.b", true),
    ("i", "A.B", true),
    ("s", "a\nb", true),
    ("m", "x\na1b\ny", true),
    ("is", "A\nB", true),
  ] {
    assert_eq!(regexp_like(text, pattern, flag, &cache)?, expected);
    assert_eq!(regexp_like(text, pattern, flag, &cache)?, expected);
  }
  assert_eq!(cache.borrow().slot_cnt(), 5);
  assert!(!regexp_like("A.B", pattern, "", &cache)?);
  assert!(!regexp_like("a\nb", pattern, "", &cache)?);
  assert!(!regexp_like("x\na1b\ny", pattern, "", &cache)?);
  assert!(!regexp_like("A\nB", pattern, "i", &cache)?);
  Ok(())
}

#[test]
fn clone_copies_patterns_into_an_independent_store() -> Result<()> {
  let cache = RefCell::new(RegexStore::default());
  assert!(regexp_like("ABC", "abc", "i", &cache)?);
  assert!(regexp_like("xyz", "xy.", "", &cache)?);
  let cloned = RefCell::new(cache.borrow().clone());
  assert_eq!(cloned.borrow().slot_cnt(), 2);
  assert!(regexp_like("ABC", "abc", "i", &cloned)?);
  assert!(regexp_like("xyz", "xy.", "", &cloned)?);
  assert!(regexp_like("fresh", "fresh", "", &cache)?);
  assert_eq!(cache.borrow().slot_cnt(), 3);
  assert_eq!(cloned.borrow().slot_cnt(), 2);
  Ok(())
}
