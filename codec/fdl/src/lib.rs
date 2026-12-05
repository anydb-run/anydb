//! Apache Fory IDL parser, validator and self-contained Rust source generator.
//!
//! The crate parses the official `.fdl` grammar with a hand-written lexer and
//! recursive-descent parser, validates tags, type ids, references and value
//! cycles, then renders Rust models that implement the `anydb_fory` traits
//! directly. No derive macro, `syn` or `quote` is involved.
//!
//! Every public item is reachable from the crate root.

mod ast;
mod check;
mod error;
mod lex;
mod meta;
mod parse;
mod render;
mod resolve;

pub use ast::{
  Decl, EnumDecl, EnumValue, FdlFile, Field, Import, ListType, MapType, Message, OptionDecl,
  OptionValue, Package, Scalar, Span, TypeExpr, TypeId, TypeOption, Union,
};
pub use error::{Error, ErrorKind, Result};
pub use meta::{ForyDeclKind, ForyFieldMeta, ForySchemaMeta};
pub use render::render_rust;

use crate::check::validate;

/// Parses a `.fdl` source string without semantic validation.
pub fn parse(src: &str) -> Result<FdlFile<'_>> {
  parse::parse(src)
}

/// Parses and fully validates a `.fdl` source string.
pub fn parse_checked(src: &str) -> Result<FdlFile<'_>> {
  let file = parse(src)?;
  validate(&file)?;
  Ok(file)
}

/// Parses, validates and renders a `.fdl` source string as Rust code.
pub fn to_rust(src: &str) -> Result<String> {
  render_rust(&parse_checked(src)?)
}
