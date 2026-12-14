//! Policy expression trees and their barrier split.

use anydb_base::ScopeId;

use super::{RlsError, RlsPred, RlsResult, RlsRow};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RlsExpr {
  /// Always true.
  True,
  /// Always false.
  False,
  /// One caller-supplied predicate.
  Pred(RlsPred),
  /// Mode A `_scope_id = id`.
  Scope(ScopeId),
  /// Every operand must hold.
  And(Vec<Self>),
  /// At least one operand must hold.
  Or(Vec<Self>),
  /// Operand must not hold.
  Not(Box<Self>),
}

impl RlsExpr {
  /// Builds one predicate leaf.
  #[inline]
  pub fn pred(name: impl Into<Box<str>>, leakproof: bool) -> Self {
    Self::Pred(RlsPred::new(name, leakproof))
  }

  /// Combines operands with `AND`, removing `TRUE` and short-circuiting `FALSE`.
  pub fn and_li(item_li: Vec<Self>) -> Self {
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li {
      match item {
        Self::True => {}
        Self::False => return Self::False,
        Self::And(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      0 => Self::True,
      1 => out.pop().unwrap_or(Self::True),
      _ => Self::And(out),
    }
  }

  /// Combines operands with `OR`, removing `FALSE` and short-circuiting `TRUE`.
  pub fn or_li(item_li: Vec<Self>) -> Self {
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li {
      match item {
        Self::False => {}
        Self::True => return Self::True,
        Self::Or(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      0 => Self::False,
      1 => out.pop().unwrap_or(Self::False),
      _ => Self::Or(out),
    }
  }

  /// Marks every predicate leaf as `LEAKPROOF`.
  ///
  /// A catalog `LEAKPROOF` policy flag applies to the whole policy expression,
  /// even when its leaves were built as opaque predicates.
  pub fn into_leakproof(self) -> Self {
    match self {
      Self::Pred(pred) => Self::Pred(RlsPred {
        leakproof: true,
        ..pred
      }),
      Self::And(item_li) => Self::And(item_li.into_iter().map(Self::into_leakproof).collect()),
      Self::Or(item_li) => Self::Or(item_li.into_iter().map(Self::into_leakproof).collect()),
      Self::Not(inner) => Self::Not(Box::new(inner.into_leakproof())),
      other => other,
    }
  }

  /// Whether no non-`LEAKPROOF` predicate occurs in the expression.
  pub fn is_leakproof(&self) -> bool {
    match self {
      Self::True | Self::False | Self::Scope(_) => true,
      Self::Pred(pred) => pred.leakproof,
      Self::And(item_li) | Self::Or(item_li) => item_li.iter().all(Self::is_leakproof),
      Self::Not(inner) => inner.is_leakproof(),
    }
  }

  /// Whether the expression is constantly true.
  #[inline]
  pub const fn is_true(&self) -> bool {
    matches!(self, Self::True)
  }

  /// Whether the expression is constantly false.
  #[inline]
  pub const fn is_false(&self) -> bool {
    matches!(self, Self::False)
  }

  /// Whether `name` occurs as a predicate leaf anywhere in the expression.
  pub fn contains_pred(&self, name: &str) -> bool {
    match self {
      Self::Pred(pred) => pred.name.as_ref() == name,
      Self::And(item_li) | Self::Or(item_li) => item_li.iter().any(|item| item.contains_pred(name)),
      Self::Not(inner) => inner.contains_pred(name),
      Self::True | Self::False | Self::Scope(_) => false,
    }
  }

  /// Splits the expression into a leakproof pushdown part and a local part.
  ///
  /// An `AND` splits per operand, so its leakproof conjuncts still reach the
  /// storage layer. An `OR` is pushed as a whole only when every disjunct is
  /// leakproof; otherwise the complete `OR` stays above the barrier, because
  /// evaluating a non-leakproof disjunct first could leak a hidden row.
  pub fn split_pushdown(&self) -> (Self, Self) {
    match self {
      Self::And(item_li) => {
        let mut push_li = Vec::with_capacity(item_li.len());
        let mut local_li = Vec::with_capacity(item_li.len());
        for item in item_li {
          let (push, local) = item.split_pushdown();
          push_li.push(push);
          local_li.push(local);
        }
        (Self::and_li(push_li), Self::and_li(local_li))
      }
      _ if self.is_leakproof() => (self.clone(), Self::True),
      _ => (Self::True, self.clone()),
    }
  }

  /// Evaluates the expression against one partially evaluated row.
  pub fn eval(&self, row: &RlsRow) -> RlsResult<bool> {
    match self {
      Self::True => Ok(true),
      Self::False => Ok(false),
      Self::Pred(pred) => row
        .pred_li
        .get(pred.name.as_ref())
        .copied()
        .ok_or_else(|| RlsError::MissingPredicate(pred.name.clone())),
      Self::Scope(scope) => Ok(row.scope_id == Some(*scope)),
      Self::And(item_li) => {
        for item in item_li {
          if !item.eval(row)? {
            return Ok(false);
          }
        }
        Ok(true)
      }
      Self::Or(item_li) => {
        for item in item_li {
          if item.eval(row)? {
            return Ok(true);
          }
        }
        Ok(false)
      }
      Self::Not(inner) => Ok(!inner.eval(row)?),
    }
  }
}
