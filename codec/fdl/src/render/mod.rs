//! Rust code renderer for the schema AST.
//!
//! Generated models implement `anydb_fory` traits directly and use absolute
//! crate paths so a user declaration never collides with an import.

mod ctx;
mod emit;
pub(crate) mod ident;
mod order;

use self::ctx::RenderCtx;
pub(crate) use self::ident::{
  is_reserved_decl_name, is_reserved_module_name, pascal_case, rust_ident, snake_case,
};
use crate::{
  ast::{Decl, FdlFile, Field, Scalar, TypeExpr},
  error::Result,
};

/// Fixed first line of every generated file.
const HEADER: &str = "// DON'T EDIT , GEN BY anydb_fdl";
/// One Rust indentation level.
const INDENT: &str = "  ";

/// Renders one schema as a self-contained Rust model.
///
/// The AST is validated first, so a direct call cannot emit code that panics
/// or fails to compile because of an unchecked declaration.
pub fn render_rust(file: &FdlFile<'_>) -> Result<String> {
  file.validate()?;
  let ctx = RenderCtx::new(&file.decl_li);
  let feature = Feature::from_decl_li(&file.decl_li);
  let mut out = String::with_capacity(4096);
  out.push_str(HEADER);
  out.push_str("\n\n");
  if feature.any() {
    emit::render_import_li(&mut out, &feature, 0);
    out.push('\n');
  }
  if Feature::uses_bytes(&file.decl_li) {
    emit::render_fdl_bytes(&mut out, 0);
    out.push('\n');
  }
  emit::render_module(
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

#[derive(Debug, Default)]
pub(crate) struct Feature {
  message: bool,
  message_field: bool,
  enum_decl: bool,
  union: bool,
  bytes: bool,
  map: bool,
  numeric: bool,
  uuid: bool,
  timestamp: bool,
  json: bool,
}

impl Feature {
  pub(crate) fn any(&self) -> bool {
    self.message || self.enum_decl || self.union
  }

  pub(crate) fn new(decl_li: &[Decl<'_>]) -> Self {
    let mut feature = Self::default();
    for decl in decl_li {
      match decl {
        Decl::Message(message) => {
          feature.message = true;
          if !message.field_li.is_empty() {
            feature.message_field = true;
          }
          for field in &message.field_li {
            feature.scan_type(&field.ty);
          }
        }
        Decl::Enum(_) => feature.enum_decl = true,
        Decl::Union(union) => {
          feature.union = true;
          for case in &union.case_li {
            feature.scan_type(&case.ty);
          }
        }
      }
    }
    feature
  }

  fn from_decl_li(decl_li: &[Decl<'_>]) -> Self {
    Self::new(decl_li)
  }

  /// Whether any declaration, at any nesting level, uses `bytes`/`jsonb`.
  pub(crate) fn uses_bytes(decl_li: &[Decl<'_>]) -> bool {
    decl_li.iter().any(|decl| match decl {
      Decl::Message(message) => {
        message
          .field_li
          .iter()
          .any(|field| type_uses_bytes(&field.ty))
          || Self::uses_bytes(&message.decl_li)
      }
      Decl::Enum(_) => false,
      Decl::Union(union) => union.case_li.iter().any(|case| type_uses_bytes(&case.ty)),
    })
  }

  fn scan_type(&mut self, ty: &TypeExpr<'_>) {
    match ty {
      TypeExpr::Scalar(kind) => match kind {
        Scalar::Bytes | Scalar::Jsonb => self.bytes = true,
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

fn type_uses_bytes(ty: &TypeExpr<'_>) -> bool {
  match ty {
    TypeExpr::Scalar(Scalar::Bytes | Scalar::Jsonb) => true,
    TypeExpr::Scalar(_) | TypeExpr::Named(_) => false,
    TypeExpr::List(list) => type_uses_bytes(&list.elem),
    TypeExpr::Map(map) => type_uses_bytes(&map.key) || type_uses_bytes(&map.value),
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
