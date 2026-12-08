//! Shared parser budgets and cursor rewinds.

use anydb_sql_ir::{DEFAULT_MAX_DEPTH, Error, ParseGuard, TokenCursor};

#[test]
fn depth_budget_brackets_a_nested_production() {
  let mut guard = ParseGuard::new(2, 0);
  guard.enter().expect("first level");
  guard.enter().expect("second level");
  assert_eq!(guard.depth(), 2);
  assert_eq!(guard.enter(), Err(Error::DepthLimitExceeded));
  // A rejected enter must not consume depth, so leaving twice returns to zero.
  assert_eq!(guard.depth(), 2);
  guard.leave();
  guard.leave();
  assert_eq!(guard.depth(), 0);
  guard.enter().expect("depth is reusable after leaving");
  // A zero session limit selects the default rather than disabling the bound.
  assert_eq!(ParseGuard::new(0, 0).max_depth(), DEFAULT_MAX_DEPTH);
}

#[test]
fn node_budget_charges_one_statement_and_accepts_a_reset() {
  let mut guard = ParseGuard::new(0, 2);
  assert_eq!(guard.remaining_node_cnt(), 2);
  guard.tick(11).expect("first node");
  guard.tick(12).expect("second node");
  assert_eq!(
    guard.tick(13),
    Err(Error::Syntax {
      offset: 13,
      message: "expression exceeds the parser node limit".into(),
    })
  );
  assert_eq!(guard.node_cnt(), 2);
  guard.reset_node_budget();
  assert_eq!(guard.remaining_node_cnt(), 2);
  guard.tick(0).expect("budget reset");
}

#[test]
fn cursor_lookahead_rewinds_to_a_checkpoint() {
  let tok_li = [10u8, 20, 30];
  let mut cursor = TokenCursor::new(&tok_li);
  assert_eq!(cursor.peek(), Some(10));
  assert_eq!(cursor.peek_nth(2), Some(30));
  assert_eq!(cursor.peek_nth(3), None);
  let mark = cursor.position();
  assert_eq!(cursor.bump(), Some(10));
  assert_eq!(cursor.rest(), &[20, 30]);
  cursor.rewind(mark);
  assert_eq!(cursor.peek(), Some(10));
  cursor.rewind(usize::MAX);
  assert!(cursor.at_end());
  assert_eq!(cursor.bump(), None);
  assert!(cursor.rest().is_empty());
}

#[test]
fn cursor_nth_does_not_overflow_past_the_slice() {
  let tok_li = [1u32];
  let cursor = TokenCursor::new(&tok_li);
  assert_eq!(cursor.peek_nth(usize::MAX), None);
}
