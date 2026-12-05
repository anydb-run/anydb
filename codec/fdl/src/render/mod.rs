//! Rust code renderer for the schema AST.
//!
//! Generated models implement `anydb_fory` traits directly and use absolute
//! crate paths so a user declaration never collides with an import.

mod ctx;
mod decl;
pub(crate) mod ident;
mod preamble;
mod value;

use std::fmt::{Arguments, Write};

use self::ctx::RenderCtx;
pub(crate) use self::ident::{
  is_reserved_decl_name, is_reserved_module_name, pascal_case, rust_ident,
};
use crate::{
  ast::{Decl, FdlFile, Field, Scalar, TypeExpr},
  check::validate,
  error::Result,
};

/// Fixed first line of every generated file.
const HEADER: &str = "// DON'T EDIT , GEN BY anydb_fdl";
/// One Rust indentation level.
const INDENT: &str = "  ";

/// Emits indentation without allocating a per-line string.
fn push_indent(out: &mut String, level: usize) {
  for _ in 0..level {
    out.push_str(INDENT);
  }
}

fn line(out: &mut String, level: usize, text: &str) {
  push_indent(out, level);
  out.push_str(text);
  out.push('\n');
}

/// Writes one formatted, indented line.
fn write_line(out: &mut String, level: usize, fmt_arg: Arguments<'_>) {
  push_indent(out, level);
  let _ = Write::write_fmt(out, fmt_arg);
  out.push('\n');
}

macro_rules! wline {
  ($out:expr, $level:expr, $($arg:tt)*) => {
    $crate::render::write_line($out, $level, format_args!($($arg)*))
  };
}

pub(crate) use wline;

/// Renders one schema as a self-contained Rust model.
///
/// The AST is validated first, so a direct call cannot emit code that fails
/// because of an unchecked declaration.
pub fn render_rust(file: &FdlFile<'_>) -> Result<String> {
  validate(file)?;
  let ctx = RenderCtx::new(&file.decl_li);
  let full = Feature::new(&file.decl_li);
  let scope = Feature::scope(&file.decl_li);
  let mut out = String::with_capacity(4096);
  out.push_str(HEADER);
  out.push_str("\n\n");
  if scope.any() {
    preamble::render_import_li(&mut out, &scope, 0);
    out.push('\n');
  }
  if full.bin {
    preamble::render_fdl_bin(&mut out, 0);
    out.push('\n');
  }
  decl::render_module(
    &ctx,
    &file.decl_li,
    &mut Vec::new(),
    &mut Vec::new(),
    0,
    &mut out,
  );
  if !out.ends_with('\n') {
    out.push('\n');
  }
  Ok(out)
}

/// Imports and helper types used by one module subtree.
#[derive(Debug, Default)]
pub(crate) struct Feature {
  message: bool,
  message_field: bool,
  enum_decl: bool,
  union: bool,
  bin: bool,
  map: bool,
  numeric: bool,
  uuid: bool,
  timestamp: bool,
  json: bool,
}

impl Feature {
  /// Scans every declaration, including nested messages.
  pub(crate) fn new(decl_li: &[Decl<'_>]) -> Self {
    let mut feature = Self::default();
    for decl in decl_li {
      feature.scan_decl(decl, true);
    }
    feature
  }

  /// Scans only the declarations rendered in one module scope.
  pub(crate) fn scope(decl_li: &[Decl<'_>]) -> Self {
    let mut feature = Self::default();
    for decl in decl_li {
      feature.scan_decl(decl, false);
    }
    feature
  }

  pub(crate) fn any(&self) -> bool {
    self.message || self.enum_decl || self.union
  }

  fn scan_decl(&mut self, decl: &Decl<'_>, recurse: bool) {
    match decl {
      Decl::Message(message) => {
        self.message = true;
        if !message.field_li.is_empty() {
          self.message_field = true;
        }
        for field in &message.field_li {
          self.scan_type(&field.ty);
        }
        if recurse {
          for child in &message.decl_li {
            self.scan_decl(child, true);
          }
        }
      }
      Decl::Enum(_) => self.enum_decl = true,
      Decl::Union(union) => {
        self.union = true;
        for case in &union.case_li {
          self.scan_type(&case.ty);
        }
      }
    }
  }

  fn scan_type(&mut self, ty: &TypeExpr<'_>) {
    match ty {
      TypeExpr::Scalar(kind) => match kind {
        Scalar::Bytes | Scalar::Jsonb => self.bin = true,
        Scalar::Uuid => self.uuid = true,
        Scalar::Timestamp => self.timestamp = true,
        Scalar::Decimal => self.numeric = true,
        Scalar::Json => self.json = true,
        _ => {}
      },
      TypeExpr::Named(_) => {}
      TypeExpr::List(list) => self.scan_type(&list.elem),
      TypeExpr::Map(map) => {
        self.map = true;
        self.scan_type(&map.key);
        self.scan_type(&map.value);
      }
    }
  }
}

pub(crate) fn field_desc(field: &Field<'_>) -> String {
  let mut out = String::new();
  if field.optional {
    out.push_str("optional ");
  }
  if field.reference {
    out.push_str("ref ");
  }
  out.push_str(&type_desc(&field.ty));
  out
}

fn type_desc(ty: &TypeExpr<'_>) -> String {
  match ty {
    TypeExpr::Scalar(kind) => ctx::scalar_desc(*kind).to_string(),
    TypeExpr::Named(path) => path.to_string(),
    TypeExpr::List(list) => {
      let mut elem = String::new();
      if list.optional {
        elem.push_str("optional ");
      }
      if list.reference {
        elem.push_str("ref ");
      }
      elem.push_str(&type_desc(&list.elem));
      format!("list<{elem}>")
    }
    TypeExpr::Map(map) => {
      let mut value = String::new();
      if map.value_optional {
        value.push_str("optional ");
      }
      if map.value_reference {
        value.push_str("ref ");
      }
      value.push_str(&type_desc(&map.value));
      format!("map<{}, {value}>", type_desc(&map.key))
    }
  }
}

pub(crate) fn is_collection(ty: &TypeExpr<'_>) -> bool {
  matches!(ty, TypeExpr::List(_) | TypeExpr::Map(..))
}
