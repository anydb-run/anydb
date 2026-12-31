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
fn node_budget_is_charged_per_expression_without_resetting_the_statement() {
  let mut guard = ParseGuard::new(0, 2);
  assert_eq!(guard.remaining_node_cnt(), 2);
  guard.tick(11).expect("first node");
  guard.tick(12).expect("second node");
  let exhausted = Err(Error::Syntax {
    offset: 13,
    message: "expression exceeds the parser node limit".into(),
  });
  assert_eq!(guard.tick(13), exhausted);
  assert_eq!(guard.node_cnt(), 2);
  assert_eq!(guard.statement_node_cnt(), 2);

  // The local cursor reset lets the next expression start at zero, but the
  // statement quota is already spent, so it still cannot be bypassed.
  guard.reset_node_budget();
  assert_eq!(guard.node_cnt(), 0);
  assert_eq!(guard.remaining_node_cnt(), 2);
  assert_eq!(guard.remaining_statement_node_cnt(), 0);
  assert_eq!(
    guard.tick(14),
    Err(Error::Syntax {
      offset: 14,
      message: "expression exceeds the parser node limit".into(),
    })
  );
  assert_eq!(guard.statement_node_cnt(), 2);
}

#[test]
fn a_fresh_statement_spends_one_quota_across_expressions() {
  let mut guard = ParseGuard::new(0, 4);
  guard.tick(1).expect("first expression node");
  guard.tick(2).expect("first expression node");
  guard.reset_node_budget();
  guard.tick(3).expect("second expression node");
  guard.tick(4).expect("second expression node");
  assert_eq!(guard.remaining_statement_node_cnt(), 0);
  guard.reset_node_budget();
  assert_eq!(
    guard.tick(5),
    Err(Error::Syntax {
      offset: 5,
      message: "expression exceeds the parser node limit".into(),
    })
  );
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
