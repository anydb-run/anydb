//! Shared node and depth budget for untrusted `tsquery` construction.

use crate::{error::TsError, query::TsQuery};

/// Maximum operator nesting accepted from untrusted `tsquery` text.
pub(crate) const MAX_QUERY_DEPTH: usize = 256;
/// Maximum AST nodes accepted from untrusted `tsquery` text.
///
/// This bounds parse, evaluation, display and drop work so a hostile phrase
/// chain cannot exhaust memory or the stack.
pub(crate) const MAX_QUERY_NODE: usize = 2_048;
/// Maximum input byte length accepted by untrusted query parsers.
///
/// Rejects multi-megabyte whitespace or stop-word-only inputs in O(1) before
/// language detection or tokenization runs.
pub const MAX_QUERY_BYTES: usize = 65_536;
/// Error raised when [`MAX_QUERY_NODE`] is exceeded.
pub(crate) const MAX_NODE_ERR: &str = "tsquery exceeds maximum node count";
/// Error raised when [`MAX_QUERY_DEPTH`] is exceeded.
pub(crate) const MAX_DEPTH_ERR: &str = "tsquery nesting too deep";
/// Error raised when [`MAX_QUERY_BYTES`] is exceeded.
pub(crate) const MAX_BYTES_ERR: &str = "tsquery exceeds maximum byte length";

/// Rejects oversized query strings before language detection or parsing.
#[inline]
pub const fn check_query_bytes(input: &str) -> Result<(), TsError> {
  if input.len() > MAX_QUERY_BYTES {
    return Err(TsError::Syntax(MAX_BYTES_ERR));
  }
  Ok(())
}

/// Validates that a sequence of parsed sub-queries fits inside the shared node and depth budgets.
pub fn check_query_li_budget<'a>(
  query_li: impl IntoIterator<Item = &'a TsQuery>,
) -> Result<(), TsError> {
  let mut budget = QueryBudget::new();
  for query in query_li {
    budget.charge_tree(query)?;
  }
  Ok(())
}

/// Iterative node count and nesting depth of one query tree.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueryShape {
  /// Number of enum nodes in the tree.
  pub(crate) node_cnt: usize,
  /// Longest root-to-leaf node count.
  pub(crate) depth: usize,
}

/// Running node budget shared by every query parser.
pub(crate) struct QueryBudget {
  node_cnt: usize,
}

impl QueryBudget {
  /// Starts an empty budget.
  pub(crate) const fn new() -> Self {
    Self { node_cnt: 0 }
  }

  /// Charges `count` nodes against the shared limit.
  pub(crate) fn charge(&mut self, count: usize) -> Result<(), TsError> {
    self.node_cnt = self.node_cnt.saturating_add(count);
    if self.node_cnt > MAX_QUERY_NODE {
      return Err(TsError::Syntax(MAX_NODE_ERR));
    }
    Ok(())
  }

  /// Charges one already-built term tree, rejecting excessive depth.
  pub(crate) fn charge_tree(&mut self, query: &TsQuery) -> Result<(), TsError> {
    let shape = query_shape(query);
    if shape.depth > MAX_QUERY_DEPTH {
      return Err(TsError::Syntax(MAX_DEPTH_ERR));
    }
    self.charge(shape.node_cnt)
  }
}

/// Counts nodes and computes nesting depth without recursion.
pub(crate) fn query_shape(query: &TsQuery) -> QueryShape {
  let mut shape = QueryShape::default();
  let mut stack = vec![(query, 1_usize)];
  while let Some((node, depth)) = stack.pop() {
    shape.node_cnt = shape.node_cnt.saturating_add(1);
    shape.depth = shape.depth.max(depth);
    match node {
      TsQuery::Lexeme(_) | TsQuery::Prefix(_) => {}
      TsQuery::Weighted { query, .. } | TsQuery::Not(query) => {
        stack.push((query, depth.saturating_add(1)));
      }
      TsQuery::And(item_li) | TsQuery::Or(item_li) => {
        let child_depth = depth.saturating_add(1);
        stack.extend(item_li.iter().map(|item| (item, child_depth)));
      }
      TsQuery::Phrase(item_li) => {
        let child_depth = depth.saturating_add(1);
        stack.extend(item_li.iter().map(|(item, _)| (item, child_depth)));
      }
      TsQuery::PhraseRange { left, right, .. } => {
        let child_depth = depth.saturating_add(1);
        stack.push((left, child_depth));
        stack.push((right, child_depth));
      }
    }
  }
  shape
}
