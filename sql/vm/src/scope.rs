use anydb_base::OwnedDatum;
use hipstr::LocalHipStr;

use crate::{Error, Result};

/// One named variable inside a frame.
#[derive(Debug, Clone, PartialEq)]
pub struct VarSlot {
  /// Declared name.
  pub name: LocalHipStr<'static>,
  /// Current value.
  pub value: OwnedDatum,
  /// Whether assignments are rejected.
  pub constant: bool,
}

/// Lexical variable scope backed by one flat slot vector.
///
/// `frame_base_li` records where each active frame starts, so entering and
/// leaving a block never allocates an inner vector and `pop_frame` is one
/// `truncate`. Lookup still walks frames innermost-first, which is correct and
/// cache-friendly for the handful of variables a routine typically declares.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct VarScope {
  slot_li: Vec<VarSlot>,
  frame_base_li: Vec<usize>,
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

  /// Declares a variable in the innermost frame.
  pub fn declare(
    &mut self,
    name: impl Into<LocalHipStr<'static>>,
    value: OwnedDatum,
    constant: bool,
  ) -> Result<()> {
    let name = name.into();
    let base = self.frame_base_li.last().copied().unwrap_or(0);
    if self.slot_li[base..].iter().any(|slot| slot.name == name) {
      return Err(Error::DuplicateVar(name));
    }
    self.slot_li.push(VarSlot {
      name,
      value,
      constant,
    });
    Ok(())
  }

  /// Looks a variable up from the innermost frame outwards.
  pub fn lookup(&self, name: &str) -> Option<&OwnedDatum> {
    self
      .slot_li
      .iter()
      .rev()
      .find(|slot| slot.name == name)
      .map(|slot| &slot.value)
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

  /// Assigns a new value, rejecting constants and missing names.
  pub fn assign(&mut self, name: &str, value: OwnedDatum) -> Result<()> {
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
  pub(crate) fn assign_slot(&mut self, index: usize, value: OwnedDatum) {
    if let Some(slot) = self.slot_li.get_mut(index) {
      slot.value = value;
    }
  }

  /// Whether any active frame declares `name`.
  pub fn contains(&self, name: &str) -> bool {
    self.lookup(name).is_some()
  }
}
