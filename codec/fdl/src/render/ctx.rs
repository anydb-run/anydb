//! Renderer symbol table and type-expression mapping.

use core::cmp::Ordering;

use anydb_fory::{FieldSortKey, ForyType, to_snake_case, type_id as wire};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  ast::{Decl, Field, Scalar, TypeExpr},
  meta::ForyDeclKind,
  render::{
    ident::{pascal_case, rust_ident},
    is_collection,
  },
  resolve::resolve_path,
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
        module.push(rust_ident(&to_snake_case(simple)));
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
    let owner_path = join_scope(scope);
    resolve_path(&owner_path, path, |candidate| {
      self.index.get(candidate).copied()
    })
    .and_then(|index| self.info_li.get(index as usize))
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
      TypeExpr::Scalar(Scalar::Bytes | Scalar::Jsonb) => fdl_bin_path(module),
      TypeExpr::Scalar(kind) => scalar_rust(*kind).to_string(),
      // Validation guarantees that a named type resolves, so the raw path is
      // only a total fallback the renderer never takes.
      TypeExpr::Named(path) => self
        .resolve(scope, path.as_str())
        .map_or_else(|| path.to_string(), |info| self.rust_path(info, module)),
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
      TypeExpr::Scalar(kind) => format!("ForyType::{:?}", scalar_fory_type(*kind)),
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
      TypeExpr::Scalar(kind) => scalar_fory_type(*kind).wire_id(),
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

/// Computes the canonical field order shared with `anydb_fory::TypeDef`.
pub(crate) fn canonical_order(
  ctx: &RenderCtx<'_>,
  field_li: &[Field<'_>],
  scope: &[&str],
) -> Vec<usize> {
  // Name-identified fields compare by their canonical snake_case name, as
  // Apache Fory does; precompute it once instead of per comparison.
  let snake_li: Vec<String> = field_li
    .iter()
    .map(|field| to_snake_case(field.name))
    .collect();
  let key_li: Vec<FieldSortKey<'_>> = field_li
    .iter()
    .zip(&snake_li)
    .map(|(field, name)| sort_key(ctx, field, name, scope))
    .collect();
  let mut order_li: Vec<usize> = (0..field_li.len()).collect();
  order_li.sort_by(|&left, &right| {
    let (Some(left_key), Some(right_key)) = (key_li.get(left), key_li.get(right)) else {
      return Ordering::Equal;
    };
    left_key.compare(right_key)
  });
  order_li
}

fn sort_key<'n>(
  ctx: &RenderCtx<'_>,
  field: &Field<'_>,
  name: &'n str,
  scope: &[&str],
) -> FieldSortKey<'n> {
  let (primitive, compressed, sort_size, wire_id) = match &field.ty {
    TypeExpr::Scalar(kind) => {
      let ty = scalar_fory_type(*kind);
      (
        ty.is_primitive(),
        ty.is_compressed(),
        ty.primitive_sort_size(),
        ty.wire_id(),
      )
    }
    TypeExpr::Named(_) | TypeExpr::List(_) | TypeExpr::Map(..) => {
      (false, false, 0, ctx.wire_id(&field.ty, scope))
    }
  };
  FieldSortKey {
    tag: field.tag,
    name,
    nullable: field.optional,
    primitive,
    compressed,
    sort_size,
    wire_id,
  }
}

pub(crate) fn fdl_bin_path(module: &[String]) -> String {
  let mut out = String::new();
  for _ in 0..module.len() {
    out.push_str("super::");
  }
  out.push_str("FdlBytes");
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
    Scalar::Decimal => "SqlDecimal",
    Scalar::Json => "Value",
  }
}

const fn scalar_fory_type(kind: Scalar) -> ForyType {
  match kind {
    Scalar::Bool => ForyType::Bool,
    Scalar::I8 => ForyType::I8,
    Scalar::U8 => ForyType::U8,
    Scalar::I16 => ForyType::I16,
    Scalar::U16 => ForyType::U16,
    Scalar::I32 => ForyType::I32,
    Scalar::U32 => ForyType::U32,
    Scalar::I64 => ForyType::I64,
    Scalar::U64 => ForyType::U64,
    Scalar::I128 => ForyType::I128,
    Scalar::U128 => ForyType::U128,
    Scalar::F32 => ForyType::F32,
    Scalar::F64 => ForyType::F64,
    Scalar::Text => ForyType::Text,
    Scalar::Bytes => ForyType::Bytes,
    Scalar::Uuid => ForyType::Uuid,
    Scalar::Timestamp => ForyType::Timestamp,
    Scalar::Decimal => ForyType::Decimal,
    Scalar::Json => ForyType::Json,
    Scalar::Jsonb => ForyType::Jsonb,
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
