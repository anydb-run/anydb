//! Parser primitives shared by the dialect front ends.
//!
//! Every recursive-descent front end needs the same three budgets: a cursor
//! over one statement's token slice, a recursion-depth bound that keeps later
//! recursive rewrites inside the stack, and a node budget that bounds
//! left-deep expression chains. Keeping them here means the MariaDB and Oracle
//! parsers cannot drift into two different limits.

use crate::{Error, Result};

/// Default recursion depth of one statement when the session selects none.
pub const DEFAULT_MAX_DEPTH: u16 = 100;

/// Default number of expression nodes accepted by one statement.
pub const DEFAULT_MAX_NODE_CNT: u32 = 4096;

/// Recursion-depth and expression-node budgets of one statement.
///
/// `enter` and `leave` bracket one recursive production; `tick` charges every
/// expression node the parser creates. A zero limit selects the default, so a
/// session option that carries `0` never disables the budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseGuard {
  depth: u16,
  max_depth: u16,
  /// Nodes charged inside the current top-level expression.
  node_cnt: u32,
  /// Nodes charged across the whole statement; only construction resets it.
  stmt_node_cnt: u32,
  max_node_cnt: u32,
}

impl Default for ParseGuard {
  fn default() -> Self {
    Self::new(0, 0)
  }
}

impl ParseGuard {
  /// Builds a guard, replacing zero limits with the crate defaults.
  pub const fn new(max_depth: u16, max_node_cnt: u32) -> Self {
    Self {
      depth: 0,
      max_depth: if max_depth == 0 {
        DEFAULT_MAX_DEPTH
      } else {
        max_depth
      },
      node_cnt: 0,
      stmt_node_cnt: 0,
      max_node_cnt: if max_node_cnt == 0 {
        DEFAULT_MAX_NODE_CNT
      } else {
        max_node_cnt
      },
    }
  }

  /// Current recursion depth.
  #[inline]
  pub const fn depth(&self) -> u16 {
    self.depth
  }

  /// Largest accepted recursion depth.
  #[inline]
  pub const fn max_depth(&self) -> u16 {
    self.max_depth
  }

  /// Expression nodes charged inside the current top-level expression.
  #[inline]
  pub const fn node_cnt(&self) -> u32 {
    self.node_cnt
  }

  /// Expression nodes charged across the whole statement.
  #[inline]
  pub const fn statement_node_cnt(&self) -> u32 {
    self.stmt_node_cnt
  }

  /// Expression nodes still available to the current top-level expression.
  #[inline]
  pub const fn remaining_node_cnt(&self) -> u32 {
    self.max_node_cnt.saturating_sub(self.node_cnt)
  }

  /// Expression nodes still available to the whole statement.
  #[inline]
  pub const fn remaining_statement_node_cnt(&self) -> u32 {
    self.max_node_cnt.saturating_sub(self.stmt_node_cnt)
  }

  /// Raises the recursion depth, reporting exhaustion without changing it.
  ///
  /// # Errors
  ///
  /// Returns [`Error::DepthLimitExceeded`] once the statement is nested deeper
  /// than the configured limit.
  pub fn enter(&mut self) -> Result<()> {
    if self.depth >= self.max_depth {
      return Err(Error::DepthLimitExceeded);
    }
    self.depth += 1;
    Ok(())
  }

  /// Lowers the recursion depth after a guarded production returns.
  #[inline]
  pub fn leave(&mut self) {
    self.depth = self.depth.saturating_sub(1);
  }

  /// Charges one expression node.
  ///
  /// # Errors
  ///
  /// Returns a syntax error at `offset` when the statement exceeds the node
  /// budget.
  pub fn tick(&mut self, offset: usize) -> Result<()> {
    // The statement budget is authoritative: a multi-expression statement
    // cannot exceed it by resetting the per-expression cursor.
    if self.stmt_node_cnt >= self.max_node_cnt {
      return Err(Error::Syntax {
        offset,
        message: "expression exceeds the parser node limit".into(),
      });
    }
    self.node_cnt += 1;
    self.stmt_node_cnt += 1;
    Ok(())
  }

  /// Starts a fresh expression-node budget for the next top-level expression.
  ///
  /// Only the local cursor is cleared; [`ParseGuard::statement_node_cnt`] keeps
  /// charging every expression of the statement, so a list of expressions still
  /// shares one statement-wide node quota.
  #[inline]
  pub fn reset_node_budget(&mut self) {
    self.node_cnt = 0;
  }
}

/// Indexed cursor over one statement's token slice.
///
/// The cursor never copies the token slice; `bump` stops at the end instead of
/// running past it, and a checkpoint can rewind a bounded lookahead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenCursor<'a, T: Copy> {
  tok_li: &'a [T],
  idx: usize,
}

impl<'a, T: Copy> TokenCursor<'a, T> {
  /// Wraps one token slice at its first token.
  pub const fn new(tok_li: &'a [T]) -> Self {
    Self { tok_li, idx: 0 }
  }

  /// Index of the next token.
  #[inline]
  pub const fn position(&self) -> usize {
    self.idx
  }

  /// Whether every token has been consumed.
  #[inline]
  pub fn at_end(&self) -> bool {
    self.idx >= self.tok_li.len()
  }

  /// Returns the next token without consuming it.
  #[inline]
  pub fn peek(&self) -> Option<T> {
    self.tok_li.get(self.idx).copied()
  }

  /// Returns the token `ahead` positions after the cursor.
  #[inline]
  pub fn peek_nth(&self, ahead: usize) -> Option<T> {
    self.tok_li.get(self.idx.checked_add(ahead)?).copied()
  }

  /// Consumes and returns the next token.
  #[inline]
  pub fn bump(&mut self) -> Option<T> {
    let token = self.peek()?;
    self.idx += 1;
    Some(token)
  }

  /// Restores a checkpoint taken earlier by [`TokenCursor::position`].
  ///
  /// Out-of-range marks clamp to the end of the slice, so a parser cannot
  /// rewind past the token stream.
  #[inline]
  pub fn rewind(&mut self, mark: usize) {
    self.idx = mark.min(self.tok_li.len());
  }

  /// Remaining tokens.
  #[inline]
  pub fn rest(&self) -> &'a [T] {
    self.tok_li.get(self.idx..).unwrap_or(&[])
  }
}
