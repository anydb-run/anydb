use anydb_base::OwnedDatum;

use crate::{Error, Result};

/// One named variable inside a frame.
#[derive(Debug, Clone, PartialEq)]
pub struct VarSlot {
  /// Declared name.
  pub name: String,
  /// Current value.
  pub value: OwnedDatum,
  /// Whether assignments are rejected.
  pub constant: bool,
}

/// Lexical variable scope.
///
/// Frames are searched from the innermost to the outermost, so an inner
/// `DECLARE` shadows an outer variable of the same name. A linear scan is the
/// right trade-off here: procedural blocks typically declare a handful of
/// variables, and a hash table would cost more than it saves.
#[derive(Debug, Clone, PartialEq)]
pub struct VarScope {
  frame_li: Vec<Vec<VarSlot>>,
}

impl Default for VarScope {
  fn default() -> Self {
    Self {
      frame_li: vec![Vec::new()],
    }
  }
}

impl VarScope {
  /// Creates a scope with one empty root frame.
  pub fn new() -> Self {
    Self::default()
  }

  /// Number of active frames.
  pub fn depth(&self) -> usize {
    self.frame_li.len()
  }

  /// Pushes a new innermost frame.
  pub fn push_frame(&mut self) {
    self.frame_li.push(Vec::new());
  }

  /// Pops the innermost frame, leaving the root frame in place.
  pub fn pop_frame(&mut self) -> Option<Vec<VarSlot>> {
    if self.frame_li.len() > 1 {
      self.frame_li.pop()
    } else {
      None
    }
  }

  /// Declares a variable in the innermost frame.
  pub fn declare(
    &mut self,
    name: impl Into<String>,
    value: OwnedDatum,
    constant: bool,
  ) -> Result<()> {
    let name = name.into();
    let frame = self.frame_li.last_mut().ok_or(Error::NoScopeFrame)?;
    if frame.iter().any(|slot| slot.name == name) {
      return Err(Error::DuplicateVar(name));
    }
    frame.push(VarSlot {
      name,
      value,
      constant,
    });
    Ok(())
  }

  /// Looks a variable up from the innermost frame outwards.
  pub fn lookup(&self, name: &str) -> Option<&OwnedDatum> {
    self
      .frame_li
      .iter()
      .rev()
      .flat_map(|frame| frame.iter().rev())
      .find(|slot| slot.name == name)
      .map(|slot| &slot.value)
  }

  /// Assigns a new value, rejecting constants and missing names.
  pub fn assign(&mut self, name: &str, value: OwnedDatum) -> Result<()> {
    for frame in self.frame_li.iter_mut().rev() {
      if let Some(slot) = frame.iter_mut().rev().find(|slot| slot.name == name) {
        if slot.constant {
          return Err(Error::ConstantVar(name.to_owned()));
        }
        slot.value = value;
        return Ok(());
      }
    }
    Err(Error::UndefinedVar(name.to_owned()))
  }

  /// Whether any active frame declares `name`.
  pub fn contains(&self, name: &str) -> bool {
    self.lookup(name).is_some()
  }
}
