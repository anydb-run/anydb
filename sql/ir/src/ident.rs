use core::fmt;

use hipstr::LocalHipStr;

/// One identifier as written by a client.
///
/// `quoted` records whether the dialect must preserve case and special
/// characters instead of folding the name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ident {
  /// Identifier text after the dialect decoded escape sequences.
  pub text: LocalHipStr<'static>,
  /// Whether the client quoted the identifier.
  pub quoted: bool,
}

impl Ident {
  /// Creates an unquoted identifier.
  pub fn new(text: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      text: text.into(),
      quoted: false,
    }
  }

  /// Creates a quoted identifier whose case must be preserved.
  pub fn quoted(text: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      text: text.into(),
      quoted: true,
    }
  }

  /// Borrows the identifier text.
  pub fn as_str(&self) -> &str {
    self.text.as_str()
  }
}

impl From<&str> for Ident {
  fn from(text: &str) -> Self {
    Self::new(text.to_owned())
  }
}

impl From<String> for Ident {
  fn from(text: String) -> Self {
    Self::new(text)
  }
}

impl fmt::Display for Ident {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if !self.quoted {
      return formatter.write_str(self.text.as_str());
    }
    // Double every embedded quote so a decoded `a"b` renders as `"a""b"`.
    formatter.write_str("\"")?;
    let mut first = true;
    for part in self.text.as_str().split('"') {
      if !first {
        formatter.write_str("\"\"")?;
      }
      first = false;
      formatter.write_str(part)?;
    }
    formatter.write_str("\"")
  }
}

/// A possibly qualified object name such as `schema.table`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectName {
  /// Name parts from the outermost namespace to the object.
  pub part_li: Vec<Ident>,
}

impl ObjectName {
  /// Creates a name from its already-split parts.
  pub fn new(part_li: Vec<Ident>) -> Self {
    Self { part_li }
  }

  /// Creates a single-part object name.
  pub fn simple(text: impl Into<LocalHipStr<'static>>) -> Self {
    Self {
      part_li: vec![Ident::new(text)],
    }
  }

  /// Returns the last part, which is the object name itself.
  pub fn last(&self) -> Option<&Ident> {
    self.part_li.last()
  }

  /// Returns the dotted text used by catalogs and diagnostics.
  pub fn to_dotted(&self) -> String {
    let capacity = self
      .part_li
      .iter()
      .map(|part| part.text.len())
      .sum::<usize>()
      .saturating_add(self.part_li.len().saturating_sub(1));
    let mut out = String::with_capacity(capacity);
    for (index, part) in self.part_li.iter().enumerate() {
      if index > 0 {
        out.push('.');
      }
      out.push_str(part.as_str());
    }
    out
  }
}

impl fmt::Display for ObjectName {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    for (index, part) in self.part_li.iter().enumerate() {
      if index > 0 {
        formatter.write_str(".")?;
      }
      write!(formatter, "{part}")?;
    }
    Ok(())
  }
}
