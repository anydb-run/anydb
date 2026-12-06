use anydb_base::OwnedDatum;
use hipstr::LocalHipStr;

use crate::{Error, Result, expr::RoutineExpr};

/// Value held by one routine variable.
#[derive(Debug, Clone, PartialEq)]
pub enum VarValue {
  /// One scalar SQL value.
  Scalar(OwnedDatum),
  /// One composite record, in declaration order.
  Record(Vec<OwnedDatum>),
  /// One array value, in element order.
  Array(Vec<OwnedDatum>),
}

impl VarValue {
  /// Wraps one scalar value.
  #[inline]
  pub const fn scalar(value: OwnedDatum) -> Self {
    Self::Scalar(value)
  }

  /// Borrows the scalar value; composite values yield `None`.
  #[inline]
  pub const fn as_scalar(&self) -> Option<&OwnedDatum> {
    match self {
      Self::Scalar(value) => Some(value),
      Self::Record(_) | Self::Array(_) => None,
    }
  }

  /// Consumes the value into its scalar, if it is one.
  #[inline]
  pub fn into_scalar(self) -> Option<OwnedDatum> {
    match self {
      Self::Scalar(value) => Some(value),
      Self::Record(_) | Self::Array(_) => None,
    }
  }
}

/// One addressed storage location of a routine variable.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutinePlace {
  /// Whole variable.
  Variable(LocalHipStr<'static>),
  /// Named field of a composite value.
  Field {
    /// Addressed composite.
    base: Box<RoutinePlace>,
    /// Field name.
    field: LocalHipStr<'static>,
  },
  /// Positional element of a composite or array value.
  Index {
    /// Addressed composite.
    base: Box<RoutinePlace>,
    /// Zero-based element expression.
    index: Box<RoutineExpr>,
  },
}

/// One named variable inside a frame.
#[derive(Debug, Clone, PartialEq)]
pub struct VarSlot {
  /// Declared name.
  pub name: LocalHipStr<'static>,
  /// Current value.
  pub value: VarValue,
  /// Whether assignments are rejected.
  pub constant: bool,
}

/// Lexical variable scope backed by one flat slot vector.
///
/// `frame_base_li` records where each active frame starts, so entering and
/// leaving a block never allocates an inner vector and `pop_frame` is one
/// `truncate`. Lookup still walks frames innermost-first, which is correct and
/// cache-friendly for the handful of variables a routine typically declares.
#[derive(Debug, Clone, PartialEq)]
pub struct VarScope {
  slot_li: Vec<VarSlot>,
  frame_base_li: Vec<usize>,
}

impl Default for VarScope {
  fn default() -> Self {
    Self::new()
  }
}

impl VarScope {
  /// Creates a scope with one empty root frame.
  pub fn new() -> Self {
    Self {
      slot_li: Vec::new(),
      frame_base_li: vec![0],
    }
  }

  /// Number of active frames.
  pub fn depth(&self) -> usize {
    self.frame_base_li.len()
  }

  /// Pushes a new innermost frame.
  pub fn push_frame(&mut self) {
    self.frame_base_li.push(self.slot_li.len());
  }

  /// Pops the innermost frame, leaving the root frame in place.
  pub fn pop_frame(&mut self) -> Option<Vec<VarSlot>> {
    if self.frame_base_li.len() <= 1 {
      return None;
    }
    let base = self.frame_base_li.pop()?;
    Some(self.slot_li.split_off(base))
  }

  /// Drops the innermost frame without allocating.
  #[inline]
  pub fn truncate_frame(&mut self) {
    if self.frame_base_li.len() <= 1 {
      return;
    }
    if let Some(base) = self.frame_base_li.pop() {
      self.slot_li.truncate(base);
    }
  }

  /// Declares a variable in the innermost frame and returns its slot index.
  pub fn declare(
    &mut self,
    name: impl Into<LocalHipStr<'static>>,
    value: VarValue,
    constant: bool,
  ) -> Result<usize> {
    let name = name.into();
    let base = self.frame_base_li.last().copied().unwrap_or(0);
    if self.slot_li[base..].iter().any(|slot| slot.name == name) {
      return Err(Error::DuplicateVar(name));
    }
    let index = self.slot_li.len();
    self.slot_li.push(VarSlot {
      name,
      value,
      constant,
    });
    Ok(index)
  }

  /// Slots of the root frame, which outlive every nested block.
  #[inline]
  pub fn root_slot_li(&self) -> &[VarSlot] {
    let end = self
      .frame_base_li
      .get(1)
      .copied()
      .unwrap_or(self.slot_li.len());
    &self.slot_li[..end]
  }

  /// Looks a variable up from the innermost frame outwards.
  pub fn lookup(&self, name: &str) -> Option<&VarValue> {
    self
      .slot_li
      .iter()
      .rev()
      .find(|slot| slot.name == name)
      .map(|slot| &slot.value)
  }

  /// Mutably looks a variable up from the innermost frame outwards.
  pub fn lookup_mut(&mut self, name: &str) -> Option<&mut VarSlot> {
    self.slot_li.iter_mut().rev().find(|slot| slot.name == name)
  }

  /// Returns the absolute slot index of `name`.
  pub(crate) fn slot_of(&self, name: &str) -> Option<usize> {
    self.slot_li.iter().rposition(|slot| slot.name == name)
  }

  /// Checks that `name` names a mutable variable without touching it.
  pub(crate) fn check_assignable(&self, name: &str) -> Result<()> {
    match self.slot_of(name) {
      Some(index) if self.slot_li[index].constant => {
        Err(Error::ConstantVar(self.slot_li[index].name.clone()))
      }
      Some(_) => Ok(()),
      None => Err(Error::UndefinedVar(LocalHipStr::from(name.to_owned()))),
    }
  }

  /// Assigns a new scalar value, rejecting constants and missing names.
  pub fn assign(&mut self, name: &str, value: OwnedDatum) -> Result<()> {
    self.assign_value(name, VarValue::Scalar(value))
  }

  /// Assigns a new value, rejecting constants and missing names.
  pub fn assign_value(&mut self, name: &str, value: VarValue) -> Result<()> {
    match self.slot_of(name) {
      Some(index) if self.slot_li[index].constant => {
        Err(Error::ConstantVar(self.slot_li[index].name.clone()))
      }
      Some(index) => {
        self.slot_li[index].value = value;
        Ok(())
      }
      None => Err(Error::UndefinedVar(LocalHipStr::from(name.to_owned()))),
    }
  }

  /// Overwrites the value of an already validated slot.
  pub(crate) fn assign_slot(&mut self, index: usize, value: VarValue) {
    if let Some(slot) = self.slot_li.get_mut(index) {
      slot.value = value;
    }
  }

  /// Whether any active frame declares `name`.
  pub fn contains(&self, name: &str) -> bool {
    self.lookup(name).is_some()
  }
}
