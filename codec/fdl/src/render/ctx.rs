//! Renderer symbol table and type-expression mapping.

use anydb_fory::type_id as wire;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  ast::{Decl, Field, Scalar, TypeExpr},
  meta::ForyDeclKind,
  render::{
    ident::{pascal_case, rust_ident, snake_case},
    order::scalar_wire,
  },
};

pub(crate) struct DeclInfo<'a> {
  pub(crate) decl: &'a Decl<'a>,
  pub(crate) module: Vec<String>,
  pub(crate) rust_name: String,
  pub(crate) type_id: u32,
}

pub(crate) struct RenderCtx<'a> {
  info_li: Vec<DeclInfo<'a>>,
  index: HashMap<String, u32>,
}

fn join_scope(scope: &[&str]) -> String {
  let mut path = String::new();
  for segment in scope {
    if !path.is_empty() {
      path.push('.');
    }
    path.push_str(segment);
  }
  path
}

impl<'a> RenderCtx<'a> {
  pub(crate) fn new(decl_li: &'a [Decl<'a>]) -> Self {
    let mut ctx = Self {
      info_li: Vec::new(),
      index: HashMap::new(),
    };
    ctx.collect(decl_li, &mut Vec::new(), &mut Vec::new());
    ctx.assign_type_id();
    ctx
  }

  fn collect(
    &mut self,
    decl_li: &'a [Decl<'a>],
    scope: &mut Vec<&'a str>,
    module: &mut Vec<String>,
  ) {
    for decl in decl_li {
      let simple = decl.name();
      scope.push(simple);
      let index = self.info_li.len() as u32;
      self.index.insert(join_scope(scope), index);
      self.info_li.push(DeclInfo {
        decl,
        module: module.clone(),
        rust_name: rust_ident(&pascal_case(simple)),
        type_id: 0,
      });
      if let Decl::Message(message) = decl {
        module.push(rust_ident(&snake_case(simple)));
        self.collect(&message.decl_li, scope, module);
        module.pop();
      }
      scope.pop();
    }
  }

  fn assign_type_id(&mut self) {
    let mut used: HashSet<u32> = HashSet::new();
    for info in &self.info_li {
      if let Some(id) = info.decl.id()
        && let Ok(id) = u32::try_from(id.value)
      {
        used.insert(id);
      }
    }
    // `u32::MAX` is the unknown-type sentinel, so automatic ids start below it.
    let mut next = u32::MAX - 1;
    for info in &mut self.info_li {
      if let Some(id) = info.decl.id()
        && let Ok(id) = u32::try_from(id.value)
      {
        info.type_id = id;
        continue;
      }
      while used.contains(&next) && next > 1 {
        next -= 1;
      }
      info.type_id = next;
      used.insert(next);
    }
  }

  pub(crate) fn resolve(&self, scope: &[&str], path: &str) -> Option<&DeclInfo<'a>> {
    if path.is_empty() {
      return None;
    }
    let mut candidate = String::new();
    for depth in (0..=scope.len()).rev() {
      candidate.clear();
      for segment in &scope[..depth] {
        candidate.push_str(segment);
        candidate.push('.');
      }
      candidate.push_str(path);
      if let Some(&index) = self.index.get(&candidate) {
        return self.info_li.get(index as usize);
      }
    }
    None
  }

  pub(crate) fn info_by_scope(&self, scope: &[&str]) -> Option<&DeclInfo<'a>> {
    self
      .index
      .get(&join_scope(scope))
      .and_then(|&index| self.info_li.get(index as usize))
  }

  fn rust_path(&self, info: &DeclInfo<'a>, module: &[String]) -> String {
    let common = info
      .module
      .iter()
      .zip(module)
      .take_while(|(left, right)| left == right)
      .count();
    let mut out = String::new();
    for _ in common..module.len() {
      out.push_str("super::");
    }
    for segment in &info.module[common..] {
      out.push_str(segment);
      out.push_str("::");
    }
    out.push_str(&info.rust_name);
    out
  }

  pub(crate) fn type_rust(&self, ty: &TypeExpr<'_>, scope: &[&str], module: &[String]) -> String {
    match ty {
      TypeExpr::Scalar(Scalar::Bytes | Scalar::Jsonb) => fdl_bytes_path(module),
      TypeExpr::Scalar(kind) => scalar_rust(*kind).to_string(),
      TypeExpr::Named(path) => self.resolve(scope, path.as_str()).map_or_else(
        || raw_rust_path(path.as_str()),
        |info| self.rust_path(info, module),
      ),
      TypeExpr::List(list) => {
        let elem = self.type_rust(&list.elem, scope, module);
        if list.optional {
          format!("Vec<Option<{elem}>>")
        } else {
          format!("Vec<{elem}>")
        }
      }
      TypeExpr::Map(map) => {
        let key = self.type_rust(&map.key, scope, module);
        let value = self.type_rust(&map.value, scope, module);
        if map.value_optional {
          format!("BTreeMap<{key}, Option<{value}>>")
        } else {
          format!("BTreeMap<{key}, {value}>")
        }
      }
    }
  }

  pub(crate) fn field_rust(&self, field: &Field<'_>, scope: &[&str], module: &[String]) -> String {
    let mut base = self.type_rust(&field.ty, scope, module);
    if field.reference && !is_collection(&field.ty) {
      base = format!("Box<{base}>");
    }
    if field.optional {
      format!("Option<{base}>")
    } else {
      base
    }
  }

  pub(crate) fn is_message(&self, ty: &TypeExpr<'_>, scope: &[&str]) -> bool {
    if let TypeExpr::Named(path) = ty
      && let Some(info) = self.resolve(scope, path.as_str())
    {
      return matches!(info.decl, Decl::Message(_));
    }
    false
  }

  pub(crate) fn decl_kind(&self, ty: &TypeExpr<'_>, scope: &[&str]) -> Option<ForyDeclKind> {
    let TypeExpr::Named(path) = ty else {
      return None;
    };
    self
      .resolve(scope, path.as_str())
      .map(|info| match info.decl {
        Decl::Message(_) => ForyDeclKind::Message,
        Decl::Enum(_) => ForyDeclKind::Enum,
        Decl::Union(_) => ForyDeclKind::Union,
      })
  }

  pub(crate) fn fory_type_expr(&self, ty: &TypeExpr<'_>, optional: bool, scope: &[&str]) -> String {
    let base = match ty {
      TypeExpr::Scalar(kind) => scalar_fory(*kind).to_string(),
      TypeExpr::Named(path) => {
        let info = self.resolve(scope, path.as_str());
        let kind = info.map_or(ForyDeclKind::Enum, |info| match info.decl {
          Decl::Message(_) => ForyDeclKind::Message,
          Decl::Enum(_) => ForyDeclKind::Enum,
          Decl::Union(_) => ForyDeclKind::Union,
        });
        let type_id = info.map_or(0, |info| info.type_id);
        match kind {
          ForyDeclKind::Message => format!("ForyType::Struct({type_id}u32)"),
          ForyDeclKind::Enum | ForyDeclKind::Union => {
            format!("ForyType::Enum({type_id}u32)")
          }
        }
      }
      TypeExpr::List(list) => format!(
        "ForyType::List(Box::new({}))",
        self.fory_type_expr(&list.elem, list.optional, scope)
      ),
      TypeExpr::Map(map) => format!(
        "ForyType::Map(Box::new({}), Box::new({}))",
        self.fory_type_expr(&map.key, false, scope),
        self.fory_type_expr(&map.value, map.value_optional, scope)
      ),
    };
    if optional {
      format!("ForyType::Optional(Box::new({base}))")
    } else {
      base
    }
  }

  pub(crate) fn wire_id(&self, ty: &TypeExpr<'_>, scope: &[&str]) -> u32 {
    match ty {
      TypeExpr::Scalar(kind) => scalar_wire(*kind),
      TypeExpr::Named(_) => match self.decl_kind(ty, scope) {
        Some(ForyDeclKind::Message) | None => wire::COMPATIBLE_STRUCT,
        Some(ForyDeclKind::Enum) => wire::ENUM,
        Some(ForyDeclKind::Union) => wire::TYPED_UNION,
      },
      TypeExpr::List(_) => wire::LIST,
      TypeExpr::Map(..) => wire::MAP,
    }
  }
}

pub(crate) fn fdl_bytes_path(module: &[String]) -> String {
  let mut out = String::new();
  for _ in 0..module.len() {
    out.push_str("super::");
  }
  out.push_str("FdlBytes");
  out
}

fn is_collection(ty: &TypeExpr<'_>) -> bool {
  matches!(ty, TypeExpr::List(_) | TypeExpr::Map(..))
}

fn raw_rust_path(path: &str) -> String {
  let mut segments = path
    .split('.')
    .map(str::trim)
    .filter(|segment| !segment.is_empty());
  let Some(ty) = segments.next_back() else {
    return String::new();
  };
  let mut out = String::new();
  for segment in segments {
    out.push_str(&rust_ident(&snake_case(segment)));
    out.push_str("::");
  }
  out.push_str(&rust_ident(&pascal_case(ty)));
  out
}

const fn scalar_rust(kind: Scalar) -> &'static str {
  match kind {
    Scalar::Bool => "bool",
    Scalar::I8 => "i8",
    Scalar::U8 => "u8",
    Scalar::I16 => "i16",
    Scalar::U16 => "u16",
    Scalar::I32 => "i32",
    Scalar::U32 => "u32",
    Scalar::I64 => "i64",
    Scalar::U64 => "u64",
    Scalar::I128 => "i128",
    Scalar::U128 => "u128",
    Scalar::F32 => "f32",
    Scalar::F64 => "f64",
    Scalar::Text => "String",
    Scalar::Bytes | Scalar::Jsonb => "FdlBytes",
    Scalar::Uuid => "Uuid",
    Scalar::Timestamp => "Timestamp",
    Scalar::Decimal => "PgNumeric",
    Scalar::Json => "Value",
  }
}

const fn scalar_fory(kind: Scalar) -> &'static str {
  match kind {
    Scalar::Bool => "ForyType::Bool",
    Scalar::I8 => "ForyType::I8",
    Scalar::U8 => "ForyType::U8",
    Scalar::I16 => "ForyType::I16",
    Scalar::U16 => "ForyType::U16",
    Scalar::I32 => "ForyType::I32",
    Scalar::U32 => "ForyType::U32",
    Scalar::I64 => "ForyType::I64",
    Scalar::U64 => "ForyType::U64",
    Scalar::I128 => "ForyType::I128",
    Scalar::U128 => "ForyType::U128",
    Scalar::F32 => "ForyType::F32",
    Scalar::F64 => "ForyType::F64",
    Scalar::Text => "ForyType::Text",
    Scalar::Bytes => "ForyType::Bytes",
    Scalar::Uuid => "ForyType::Uuid",
    Scalar::Timestamp => "ForyType::Timestamp",
    Scalar::Decimal => "ForyType::Decimal",
    Scalar::Json => "ForyType::Json",
    Scalar::Jsonb => "ForyType::Jsonb",
  }
}

pub(crate) const fn scalar_desc(kind: Scalar) -> &'static str {
  match kind {
    Scalar::Bool => "bool",
    Scalar::I8 => "int8",
    Scalar::U8 => "uint8",
    Scalar::I16 => "int16",
    Scalar::U16 => "uint16",
    Scalar::I32 => "int32",
    Scalar::U32 => "uint32",
    Scalar::I64 => "int64",
    Scalar::U64 => "uint64",
    Scalar::I128 => "int128",
    Scalar::U128 => "uint128",
    Scalar::F32 => "float32",
    Scalar::F64 => "float64",
    Scalar::Text => "string",
    Scalar::Bytes => "bytes",
    Scalar::Uuid => "uuid",
    Scalar::Timestamp => "timestamp",
    Scalar::Decimal => "decimal",
    Scalar::Json => "json",
    Scalar::Jsonb => "jsonb",
  }
}
