//! Structured parse and validation errors with precise source locations.

use core::{fmt, result::Result as CoreResult};
use std::error::Error as StdError;

use thiserror::Error as ThisError;

use crate::ast::Span;

/// Result alias for schema parsing and validation.
pub type Result<T> = CoreResult<T, Error>;

/// Why parsing or validation failed.
#[derive(Debug, ThisError)]
pub enum ErrorKind {
  /// A character that cannot start any token.
  #[error("unexpected character `{0}`")]
  UnexpectedChar(char),
  /// A `/* ... */` comment reaches the end of the file.
  #[error("unterminated block comment")]
  UnterminatedComment,
  /// A quoted string reaches the end of the file.
  #[error("unterminated string literal")]
  UnterminatedString,
  /// An integer literal does not fit in `i64`.
  #[error("integer literal is out of range")]
  IntOutOfRange,
  /// The parser expected one construct but found another.
  #[error("expected {expected}, found {found}")]
  UnexpectedToken {
    /// Human readable expectation.
    expected: &'static str,
    /// Token actually found.
    found: String,
  },
  /// Nested declarations or collection types exceed the parser limit.
  #[error("nesting exceeds the maximum depth of {0}")]
  NestingTooDeep(usize),
  /// A file declares `package` more than once.
  #[error("duplicate package declaration")]
  DuplicatePackage,
  /// A field tag is below one.
  #[error("tag id {0} is outside 1..2^29")]
  TagOutOfRange(i64),
  /// Tag zero is reserved by the Fory metadata grammar.
  #[error("tag id zero is reserved")]
  ZeroTag,
  /// Two fields in one structure share a tag.
  #[error("duplicate tag id {tag}, first used at line {first_line}")]
  DuplicateTag {
    /// Duplicated tag.
    tag: i64,
    /// Line of the first use.
    first_line: u32,
  },
  /// Two values in one enum share an integer.
  #[error("duplicate enum value {value}, first used at line {first_line}")]
  DuplicateEnumValue {
    /// Duplicated value.
    value: i64,
    /// Line of the first use.
    first_line: u32,
  },
  /// A declaration type id does not fit in `u32` or uses the reserved marker.
  #[error("type id {0} is outside the usable range")]
  TypeIdOutOfRange(i64),
  /// A declaration explicitly claims the unknown-type sentinel.
  #[error("type id {0} is reserved for unknown types")]
  ReservedTypeId(i64),
  /// Two declarations share a type id.
  #[error("duplicate type id {id}, first used at line {first_line}")]
  DuplicateTypeId {
    /// Duplicated type id.
    id: i64,
    /// Line of the first use.
    first_line: u32,
  },
  /// Two declarations share a fully qualified name.
  #[error("duplicate declaration `{name}`")]
  DuplicateDecl {
    /// Fully qualified name.
    name: String,
  },
  /// One declaration repeats a type option such as `id`.
  #[error("duplicate type option `{name}`")]
  DuplicateTypeOption {
    /// Option name.
    name: String,
  },
  /// Two fields, enum values or union cases share a name.
  #[error("duplicate name `{name}`")]
  DuplicateName {
    /// Duplicated name.
    name: String,
  },
  /// Two FDL spellings normalize to the same Rust identifier.
  #[error("normalized Rust name `{name}` is duplicated")]
  DuplicateRustName {
    /// Colliding Rust name.
    name: String,
  },
  /// A declaration name collides with a name the renderer emits.
  #[error("declaration name `{name}` collides with a generated Rust name")]
  ReservedRustName {
    /// Colliding declaration name.
    name: String,
  },
  /// An enum value does not fit the generated `i32` representation.
  #[error("enum value {0} is outside i32")]
  EnumValueOutOfRange(i64),
  /// A `ref` modifier appears where the generated model cannot box the value.
  #[error("field `{name}` uses `ref` where only a direct non-collection field supports it")]
  RefPositionUnsupported {
    /// Field name.
    name: String,
  },
  /// A map key cannot be ordered by the generated `BTreeMap`.
  #[error("map key type `{kind}` has no total ordering")]
  MapKeyUnsupported {
    /// Rendered key type description.
    kind: String,
  },
  /// An enum or union declares no member.
  #[error("declaration `{name}` needs at least one member")]
  EmptyDecl {
    /// Declaration name.
    name: String,
  },
  /// A field refers to a name that no declaration defines.
  #[error("undefined type `{name}`")]
  UndefinedType {
    /// Referenced name.
    name: String,
  },
  /// A message field directly holds a union, whose row wire form is unsupported.
  #[error("message field `{name}` cannot hold union type `{union}`")]
  UnionFieldUnsupported {
    /// Field name.
    name: String,
    /// Union type name.
    union: String,
  },
  /// Direct value fields form a cycle that cannot be laid out in memory.
  #[error("value cycle: {path}")]
  ValueCycle {
    /// Cycle path such as `A -> B -> A`.
    path: String,
  },
}

/// Parse or validation error with a source location and the offending line.
#[derive(Debug)]
pub struct Error {
  data: Box<ErrorData>,
}

#[derive(Debug)]
struct ErrorData {
  kind: ErrorKind,
  span: Span,
  snippet: String,
}

impl Error {
  pub(crate) fn new(kind: ErrorKind, span: Span, src: &str) -> Self {
    let line_index = span.line.saturating_sub(1) as usize;
    let snippet = src
      .lines()
      .nth(line_index)
      .unwrap_or_default()
      .trim_end_matches('\r')
      .to_string();
    Self {
      data: Box::new(ErrorData {
        kind,
        span,
        snippet,
      }),
    }
  }

  /// Failure reason.
  pub fn kind(&self) -> &ErrorKind {
    &self.data.kind
  }

  /// One-based line number.
  pub const fn line(&self) -> u32 {
    self.data.span.line
  }

  /// One-based character column.
  pub const fn col(&self) -> u32 {
    self.data.span.col
  }

  /// Text of the offending source line.
  pub fn snippet(&self) -> &str {
    &self.data.snippet
  }
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "{} at {}:{}",
      self.data.kind, self.data.span.line, self.data.span.col
    )?;
    if self.data.snippet.is_empty() {
      return Ok(());
    }
    write!(f, "\n  | {}\n  | ", self.data.snippet)?;
    for _ in 1..self.data.span.col {
      f.write_str(" ")?;
    }
    f.write_str("^")
  }
}

impl StdError for Error {
  fn source(&self) -> Option<&(dyn StdError + 'static)> {
    Some(&self.data.kind)
  }
}
