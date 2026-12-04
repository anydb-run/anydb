use std::fmt;

/// One identifier as written by a client.
///
/// `quoted` records whether the dialect must preserve case and special
/// characters instead of folding the name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ident {
  /// Identifier text after the dialect decoded escape sequences.
  pub text: String,
  /// Whether the client quoted the identifier.
  pub quoted: bool,
}

impl Ident {
  /// Creates an unquoted identifier.
  pub fn new(text: impl Into<String>) -> Self {
    Self {
      text: text.into(),
      quoted: false,
    }
  }

  /// Creates a quoted identifier whose case must be preserved.
  pub fn quoted(text: impl Into<String>) -> Self {
    Self {
      text: text.into(),
      quoted: true,
    }
  }

  /// Borrows the identifier text.
  pub fn as_str(&self) -> &str {
    &self.text
  }
}

impl From<&str> for Ident {
  fn from(text: &str) -> Self {
    Self::new(text)
  }
}

impl From<String> for Ident {
  fn from(text: String) -> Self {
    Self::new(text)
  }
}

impl fmt::Display for Ident {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.quoted {
      write!(formatter, "\"{}\"", self.text)
    } else {
      formatter.write_str(&self.text)
    }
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
  pub fn simple(text: impl Into<String>) -> Self {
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
    let mut out = String::new();
    for (index, part) in self.part_li.iter().enumerate() {
      if index > 0 {
        out.push('.');
      }
      out.push_str(part.as_str());
    }
    out
  }
}
