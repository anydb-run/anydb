//! Policy expression trees and their barrier split.

use core::mem;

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

impl Drop for RlsExpr {
  fn drop(&mut self) {
    if is_trivial_rls(self) {
      return;
    }
    let mut stack = Vec::new();
    drain_rls(self, &mut stack);
    while let Some(mut node) = stack.pop() {
      drain_rls(&mut node, &mut stack);
    }
  }
}

fn is_trivial_rls(expr: &RlsExpr) -> bool {
  match expr {
    RlsExpr::True | RlsExpr::False | RlsExpr::Pred(_) | RlsExpr::Scope(_) => true,
    RlsExpr::And(item_li) | RlsExpr::Or(item_li) => item_li.is_empty(),
    RlsExpr::Not(inner) => matches!(**inner, RlsExpr::True | RlsExpr::False),
  }
}

fn drain_rls(expr: &mut RlsExpr, stack: &mut Vec<RlsExpr>) {
  match expr {
    RlsExpr::True | RlsExpr::False | RlsExpr::Pred(_) | RlsExpr::Scope(_) => {}
    RlsExpr::And(item_li) | RlsExpr::Or(item_li) => {
      for item in mem::take(item_li) {
        stack.push(item);
      }
    }
    RlsExpr::Not(inner) => {
      if !matches!(**inner, RlsExpr::True | RlsExpr::False) {
        stack.push(mem::replace(inner.as_mut(), RlsExpr::True));
      }
    }
  }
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
    for mut item in item_li {
      match &mut item {
        Self::True => {}
        Self::False => return Self::False,
        Self::And(inner) => out.extend(mem::take(inner)),
        _ => out.push(item),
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
    for mut item in item_li {
      match &mut item {
        Self::False => {}
        Self::True => return Self::True,
        Self::Or(inner) => out.extend(mem::take(inner)),
        _ => out.push(item),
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
  pub fn into_leakproof(mut self) -> Self {
    let mut stack = vec![&mut self];
    while let Some(node) = stack.pop() {
      match node {
        Self::Pred(pred) => pred.leakproof = true,
        Self::And(item_li) | Self::Or(item_li) => stack.extend(item_li.iter_mut()),
        Self::Not(inner) => stack.push(inner.as_mut()),
        Self::True | Self::False | Self::Scope(_) => {}
      }
    }
    self
  }

  /// Whether no non-`LEAKPROOF` predicate occurs in the expression.
  pub fn is_leakproof(&self) -> bool {
    let mut stack = vec![self];
    while let Some(node) = stack.pop() {
      match node {
        Self::True | Self::False | Self::Scope(_) => {}
        Self::Pred(pred) => {
          if !pred.leakproof {
            return false;
          }
        }
        Self::And(item_li) | Self::Or(item_li) => stack.extend(item_li.iter()),
        Self::Not(inner) => stack.push(inner.as_ref()),
      }
    }
    true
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
    let mut stack = vec![self];
    while let Some(node) = stack.pop() {
      match node {
        Self::Pred(pred) => {
          if pred.name.as_ref() == name {
            return true;
          }
        }
        Self::And(item_li) | Self::Or(item_li) => stack.extend(item_li.iter()),
        Self::Not(inner) => stack.push(inner.as_ref()),
        Self::True | Self::False | Self::Scope(_) => {}
      }
    }
    false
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
