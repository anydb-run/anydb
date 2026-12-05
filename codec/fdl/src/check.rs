//! Semantic validation of a parsed schema.

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  ast::{Decl, EnumDecl, FdlFile, Field, Scalar, Span, TypeExpr},
  error::{Error, ErrorKind, Result},
  render::{is_reserved_decl_name, is_reserved_module_name, pascal_case, rust_ident, snake_case},
};

/// Fory reserves field tags at or above this bound.
const TAG_LIMIT: i64 = 1 << 29;

pub(crate) fn validate(file: &FdlFile<'_>) -> Result<()> {
  let mut checker = Checker::new(file.source());
  checker.collect(&file.decl_li, &mut Vec::new())?;
  checker.check(&file.decl_li, &mut Vec::new())?;
  checker.detect_cycle()?;
  checker.reject_union_fields(&file.decl_li, &mut Vec::new())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeclKind {
  Message,
  Enum,
  Union,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Color {
  White,
  Gray,
  Black,
}

#[derive(Clone, Copy)]
struct Edge {
  target: u32,
  span: Span,
}

struct Checker<'a> {
  src: &'a str,
  name_li: Vec<String>,
  kind_li: Vec<DeclKind>,
  index: HashMap<String, u32>,
  edge_li: Vec<Vec<Edge>>,
  node_li: Vec<u32>,
  id_li: HashMap<i64, Span>,
}

impl<'a> Checker<'a> {
  fn new(src: &'a str) -> Self {
    Self {
      src,
      name_li: Vec::new(),
      kind_li: Vec::new(),
      index: HashMap::new(),
      edge_li: Vec::new(),
      node_li: Vec::new(),
      id_li: HashMap::new(),
    }
  }

  fn err(&self, kind: ErrorKind, span: Span) -> Error {
    Error::new(kind, span, self.src)
  }

  fn collect(&mut self, decl_li: &[Decl<'a>], scope: &mut Vec<&'a str>) -> Result<()> {
    let mut type_name_set: HashSet<String> = HashSet::new();
    let mut module_name_set: HashSet<String> = HashSet::new();
    for decl in decl_li {
      let (name, kind, span, id) = match decl {
        Decl::Message(decl) => (decl.name, DeclKind::Message, decl.span, decl.id),
        Decl::Enum(decl) => (decl.name, DeclKind::Enum, decl.span, decl.id),
        Decl::Union(decl) => (decl.name, DeclKind::Union, decl.span, decl.id),
      };
      let rust_name = rust_ident(&pascal_case(name));
      if is_reserved_decl_name(&rust_name) {
        return Err(self.err(ErrorKind::ReservedRustName { name: rust_name }, span));
      }
      let path = join_path(scope, name);
      if self.index.contains_key(&path) {
        return Err(self.err(ErrorKind::DuplicateDecl { name: path }, span));
      }
      if !type_name_set.insert(rust_name.clone()) {
        return Err(self.err(ErrorKind::DuplicateRustName { name: rust_name }, span));
      }
      let node = self.name_li.len() as u32;
      self.index.insert(path.clone(), node);
      self.name_li.push(path);
      self.kind_li.push(kind);
      self.edge_li.push(Vec::new());
      if kind != DeclKind::Enum {
        self.node_li.push(node);
      }

      if let Some(id) = id {
        if id.value == u32::MAX as i64 {
          return Err(self.err(ErrorKind::ReservedTypeId(id.value), id.span));
        }
        if u32::try_from(id.value).is_err() {
          return Err(self.err(ErrorKind::TypeIdOutOfRange(id.value), id.span));
        }
        if let Some(first) = self.id_li.insert(id.value, id.span) {
          return Err(self.err(
            ErrorKind::DuplicateTypeId {
              id: id.value,
              first_line: first.line,
            },
            id.span,
          ));
        }
      }

      if let Decl::Message(decl) = decl {
        let module_name = rust_ident(&snake_case(name));
        if is_reserved_module_name(&module_name) {
          return Err(self.err(ErrorKind::ReservedRustName { name: module_name }, span));
        }
        if !module_name_set.insert(module_name.clone()) {
          return Err(self.err(ErrorKind::DuplicateRustName { name: module_name }, span));
        }
        scope.push(name);
        self.collect(&decl.decl_li, scope)?;
        scope.pop();
      }
    }
    Ok(())
  }

  fn check(&mut self, decl_li: &[Decl<'a>], scope: &mut Vec<&'a str>) -> Result<()> {
    for decl in decl_li {
      match decl {
        Decl::Message(decl) => {
          let owner = self.index[&join_path(scope, decl.name)];
          self.check_field_li(&decl.field_li, owner)?;
          scope.push(decl.name);
          self.check(&decl.decl_li, scope)?;
          scope.pop();
        }
        Decl::Enum(decl) => self.check_enum(decl)?,
        Decl::Union(decl) => {
          let owner = self.index[&join_path(scope, decl.name)];
          if decl.case_li.is_empty() {
            return Err(self.err(
              ErrorKind::EmptyDecl {
                name: decl.name.to_string(),
              },
              decl.span,
            ));
          }
          self.check_field_li(&decl.case_li, owner)?;
        }
      }
    }
    Ok(())
  }

  fn check_field_li(&mut self, field_li: &[Field<'a>], owner: u32) -> Result<()> {
    let mut tag_li: HashMap<i64, Span> = HashMap::new();
    let mut name_li: HashSet<&'a str> = HashSet::new();
    let mut rust_name_li: HashSet<String> = HashSet::new();
    for field in field_li {
      if !name_li.insert(field.name) {
        return Err(self.err(
          ErrorKind::DuplicateName {
            name: field.name.to_string(),
          },
          field.name_span,
        ));
      }
      let rust_name = rust_ident(&snake_case(field.name));
      if !rust_name_li.insert(rust_name.clone()) {
        return Err(self.err(
          ErrorKind::DuplicateRustName { name: rust_name },
          field.name_span,
        ));
      }
      if field.tag == 0 {
        return Err(self.err(ErrorKind::ZeroTag, field.tag_span));
      }
      if field.tag < 0 || field.tag >= TAG_LIMIT {
        return Err(self.err(ErrorKind::TagOutOfRange(field.tag), field.tag_span));
      }
      if let Some(first) = tag_li.insert(field.tag, field.tag_span) {
        return Err(self.err(
          ErrorKind::DuplicateTag {
            tag: field.tag,
            first_line: first.line,
          },
          field.tag_span,
        ));
      }

      self.check_type(&field.ty, owner, field.type_span)?;

      if !field.reference
        && let TypeExpr::Named(path) = &field.ty
        && let Some(target) = self.resolve(owner, path)
        && self.kind_li[target as usize] != DeclKind::Enum
      {
        self.edge_li[owner as usize].push(Edge {
          target,
          span: field.tag_span,
        });
      }
    }
    Ok(())
  }

  /// Rejects message fields that directly hold a union, whose row wire form is
  /// not supported yet. Run after cycle detection so cycles keep precedence.
  fn reject_union_fields(&self, decl_li: &[Decl<'a>], scope: &mut Vec<&'a str>) -> Result<()> {
    for decl in decl_li {
      let Decl::Message(message) = decl else {
        continue;
      };
      let owner = self.index[&join_path(scope, message.name)];
      for field in &message.field_li {
        self.reject_union_field(&field.ty, owner, field.name, field.type_span)?;
      }
      scope.push(message.name);
      self.reject_union_fields(&message.decl_li, scope)?;
      scope.pop();
    }
    Ok(())
  }

  fn reject_union_field(
    &self,
    ty: &TypeExpr<'a>,
    owner: u32,
    name: &str,
    span: Span,
  ) -> Result<()> {
    match ty {
      TypeExpr::Scalar(_) => Ok(()),
      TypeExpr::Named(path) => {
        if let Some(target) = self.resolve(owner, path)
          && self.kind_li[target as usize] == DeclKind::Union
        {
          return Err(self.err(
            ErrorKind::UnionFieldUnsupported {
              name: name.to_string(),
              union: path.to_string(),
            },
            span,
          ));
        }
        Ok(())
      }
      TypeExpr::List(list) => self.reject_union_field(&list.elem, owner, name, list.elem_span),
      TypeExpr::Map(map) => {
        self.reject_union_field(&map.key, owner, name, map.key_span)?;
        self.reject_union_field(&map.value, owner, name, map.value_span)
      }
    }
  }

  fn check_type(&self, ty: &TypeExpr<'a>, owner: u32, span: Span) -> Result<()> {
    match ty {
      TypeExpr::Scalar(_) => Ok(()),
      TypeExpr::Named(path) => {
        if self.resolve(owner, path).is_some() {
          Ok(())
        } else {
          Err(self.err(
            ErrorKind::UndefinedType {
              name: path.to_string(),
            },
            span,
          ))
        }
      }
      TypeExpr::List(list) => self.check_type(&list.elem, owner, list.elem_span),
      TypeExpr::Map(map) => {
        if !map_key_supported(&map.key) {
          return Err(self.err(
            ErrorKind::MapKeyUnsupported {
              kind: map_key_desc(&map.key),
            },
            map.key_span,
          ));
        }
        self.check_type(&map.key, owner, map.key_span)?;
        self.check_type(&map.value, owner, map.value_span)
      }
    }
  }

  fn check_enum(&self, decl: &EnumDecl<'a>) -> Result<()> {
    if decl.value_li.is_empty() {
      return Err(self.err(
        ErrorKind::EmptyDecl {
          name: decl.name.to_string(),
        },
        decl.span,
      ));
    }
    let mut value_li: HashMap<i64, Span> = HashMap::new();
    let mut name_li: HashSet<&'a str> = HashSet::new();
    let mut rust_name_li: HashSet<String> = HashSet::new();
    for value in &decl.value_li {
      if !name_li.insert(value.name) {
        return Err(self.err(
          ErrorKind::DuplicateName {
            name: value.name.to_string(),
          },
          value.span,
        ));
      }
      let rust_name = rust_ident(&pascal_case(value.name));
      if !rust_name_li.insert(rust_name.clone()) {
        return Err(self.err(ErrorKind::DuplicateRustName { name: rust_name }, value.span));
      }
      // Fory Xlang enum ordinals are non-negative `u32` values.
      if value.value < 0 || value.value > i32::MAX as i64 {
        return Err(self.err(
          ErrorKind::EnumValueOutOfRange(value.value),
          value.value_span,
        ));
      }
      if let Some(first) = value_li.insert(value.value, value.value_span) {
        return Err(self.err(
          ErrorKind::DuplicateEnumValue {
            value: value.value,
            first_line: first.line,
          },
          value.value_span,
        ));
      }
    }
    Ok(())
  }

  /// Resolves a named reference from the declaration's own path outward.
  fn resolve(&self, owner: u32, path: &str) -> Option<u32> {
    if path.is_empty() {
      return None;
    }
    let owner_path = &self.name_li[owner as usize];
    let mut candidate = String::new();
    let mut end = owner_path.len();
    loop {
      candidate.clear();
      candidate.push_str(&owner_path[..end]);
      if !candidate.is_empty() {
        candidate.push('.');
      }
      candidate.push_str(path);
      if let Some(&target) = self.index.get(&candidate) {
        return Some(target);
      }
      if end == 0 {
        return None;
      }
      end = owner_path[..end].rfind('.').unwrap_or(0);
    }
  }

  fn detect_cycle(&self) -> Result<()> {
    let mut color = vec![Color::White; self.name_li.len()];
    for &root in &self.node_li {
      if color[root as usize] != Color::White {
        continue;
      }
      color[root as usize] = Color::Gray;
      let mut stack: Vec<(u32, usize)> = vec![(root, 0)];
      while !stack.is_empty() {
        let top = stack.len() - 1;
        let (node, edge_index) = stack[top];
        if let Some(edge) = self.edge_li[node as usize].get(edge_index).copied() {
          stack[top].1 += 1;
          match color[edge.target as usize] {
            Color::White => {
              color[edge.target as usize] = Color::Gray;
              stack.push((edge.target, 0));
            }
            Color::Gray => {
              let position = stack
                .iter()
                .position(|(candidate, _)| *candidate == edge.target)
                .unwrap_or(0);
              let mut cycle: Vec<u32> = stack[position..]
                .iter()
                .map(|(candidate, _)| *candidate)
                .collect();
              cycle.push(edge.target);
              let path = cycle
                .iter()
                .map(|id| self.name_li[*id as usize].as_str())
                .collect::<Vec<_>>()
                .join(" -> ");
              return Err(self.err(ErrorKind::ValueCycle { path }, edge.span));
            }
            Color::Black => {}
          }
        } else {
          color[node as usize] = Color::Black;
          stack.pop();
        }
      }
    }
    Ok(())
  }
}

/// Whether a key type implements `Ord` in the generated `BTreeMap`.
fn map_key_supported(ty: &TypeExpr<'_>) -> bool {
  matches!(
    ty,
    TypeExpr::Scalar(
      Scalar::Bool
        | Scalar::I8
        | Scalar::U8
        | Scalar::I16
        | Scalar::U16
        | Scalar::I32
        | Scalar::U32
        | Scalar::I64
        | Scalar::U64
        | Scalar::I128
        | Scalar::U128
        | Scalar::Text
        | Scalar::Uuid
        | Scalar::Timestamp
    )
  )
}

fn map_key_desc(ty: &TypeExpr<'_>) -> String {
  match ty {
    TypeExpr::Scalar(kind) => format!("{kind:?}"),
    TypeExpr::Named(path) => path.to_string(),
    TypeExpr::List(_) => String::from("list"),
    TypeExpr::Map(..) => String::from("map"),
  }
}

fn join_path(scope: &[&str], name: &str) -> String {
  let mut path = String::new();
  for segment in scope {
    path.push_str(segment);
    path.push('.');
  }
  path.push_str(name);
  path
}
