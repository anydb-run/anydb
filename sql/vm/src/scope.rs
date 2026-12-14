use anydb_base::OwnedDatum;
use hipstr::LocalHipStr;

use crate::{Error, Result, expr::RoutineExpr};

/// One composite record with its declared field names.
///
/// Fields are addressed by exact name only: the VM performs no case folding
/// and never appends a field on assignment, so an unknown field read or write
/// fails with [`Error::BadPlace`]. Lowering therefore supplies the canonical
/// spelling and the full schema at declaration time.
///
/// A record declared without an explicit field list is valid and starts with
/// both vectors empty; PL/pgSQL lowers such an unassigned `RECORD` this way.
/// The declaration is accepted, but the record has no writable field places
/// until lowering installs a schema.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordValue {
  /// Field names in declaration order.
  pub name_li: Vec<LocalHipStr<'static>>,
  /// Field values in declaration order.
  pub item_li: Vec<OwnedDatum>,
}

impl RecordValue {
  /// Builds a record from matching names and values.
  pub fn new(name_li: Vec<LocalHipStr<'static>>, item_li: Vec<OwnedDatum>) -> Result<Self> {
    if name_li.len() != item_li.len() {
      return Err(Error::RowWidth {
        got: item_li.len(),
        want: name_li.len(),
      });
    }
    Ok(Self { name_li, item_li })
  }

  /// Builds a record whose fields are all SQL `NULL`.
  pub fn all_null(name_li: Vec<LocalHipStr<'static>>) -> Self {
    let item_li = name_li.iter().map(|_| OwnedDatum::Null).collect();
    Self { name_li, item_li }
  }

  /// Position of the exact field name `field` in declaration order.
  pub fn position(&self, field: &str) -> Option<usize> {
    self.name_li.iter().position(|name| name == field)
  }

  /// Borrows `field` by exact name.
  pub fn field(&self, field: &str) -> Option<&OwnedDatum> {
    self.position(field).and_then(|pos| self.item_li.get(pos))
  }

  /// Mutably borrows `field` by exact name.
  pub fn field_mut(&mut self, field: &str) -> Option<&mut OwnedDatum> {
    let pos = self.position(field)?;
    self.item_li.get_mut(pos)
  }
}

/// Value held by one routine variable.
#[derive(Debug, Clone, PartialEq)]
pub enum VarValue {
  /// Uninitialized value, treated as SQL `NULL`.
  ///
  /// An array declared without an initializer starts here instead of as an
  /// empty (non-null) vector, so `NOT NULL` declarations reject it and
  /// `IS NULL` observes SQL `NULL`.
  Null,
  /// One scalar SQL value.
  Scalar(OwnedDatum),
  /// One composite record, in declaration order.
  Record(RecordValue),
  /// One array value, in one-based element order.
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
      Self::Null | Self::Record(_) | Self::Array(_) => None,
    }
  }

  /// Consumes the value into its scalar, if it is one.
  ///
  /// The [`Self::Null`] placeholder consumes into SQL `NULL`.
  #[inline]
  pub fn into_scalar(self) -> Option<OwnedDatum> {
    match self {
      Self::Null => Some(OwnedDatum::Null),
      Self::Scalar(value) => Some(value),
      Self::Record(_) | Self::Array(_) => None,
    }
  }

  /// Whether the value is SQL `NULL`.
  #[inline]
  pub fn is_null(&self) -> bool {
    matches!(self, Self::Null | Self::Scalar(OwnedDatum::Null))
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
    /// One-based element expression.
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
  /// Whether an assignment of SQL `NULL` is rejected.
  pub not_null: bool,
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
    not_null: bool,
  ) -> Result<usize> {
    let name = name.into();
    if not_null && value.is_null() {
      return Err(Error::NullValueNotAllowed(name));
    }
    let base = self.frame_base_li.last().copied().unwrap_or(0);
    if self.slot_li[base..].iter().any(|slot| slot.name == name) {
      return Err(Error::DuplicateVar(name));
    }
    let index = self.slot_li.len();
    self.slot_li.push(VarSlot {
      name,
      value,
      constant,
      not_null,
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

  /// Assigns a new value, rejecting constants, missing names and `NULL` on a
  /// `NOT NULL` variable.
  pub fn assign_value(&mut self, name: &str, value: VarValue) -> Result<()> {
    match self.slot_of(name) {
      Some(index) if self.slot_li[index].constant => {
        Err(Error::ConstantVar(self.slot_li[index].name.clone()))
      }
      Some(index) if self.slot_li[index].not_null && value.is_null() => {
        Err(Error::NullValueNotAllowed(self.slot_li[index].name.clone()))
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
