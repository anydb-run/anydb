//! Semantic validation of a parsed schema.

use anydb_int::{ExtInt, Uint32};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use smallvec::SmallVec;

use crate::{
  ast::{Decl, EnumDecl, FdlFile, Field, Scalar, Span, TypeExpr},
  error::{Error, ErrorKind, Result},
};

/// Fory reserves field tags at or above this bound.
const TAG_LIMIT: i64 = 1 << 29;

pub(crate) fn validate(file: &FdlFile<'_>) -> Result<()> {
  let mut checker = Checker::new(file.source());
  checker.collect(&file.decl_li, &[])?;
  checker.check(&file.decl_li, &[])?;
  checker.detect_cycle()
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

  fn collect(&mut self, decl_li: &[Decl<'a>], scope: &[&'a str]) -> Result<()> {
    for decl in decl_li {
      let (name, kind, span, id) = match decl {
        Decl::Message(decl) => (decl.name, DeclKind::Message, decl.span, decl.id),
        Decl::Enum(decl) => (decl.name, DeclKind::Enum, decl.span, decl.id),
        Decl::Union(decl) => (decl.name, DeclKind::Union, decl.span, decl.id),
      };
      let path = join_path(scope, name);
      let node = self.name_li.len() as u32;

      if self.index.insert(path.clone(), node).is_some() {
        return Err(self.err(ErrorKind::DuplicateDecl { name: path }, span));
      }
      self.name_li.push(path);
      self.kind_li.push(kind);
      self.edge_li.push(Vec::new());
      if kind != DeclKind::Enum {
        self.node_li.push(node);
      }

      if let Some(id) = id {
        if Uint32::from_i128(i128::from(id.value)).is_err() {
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
        let mut child_scope = scope.to_vec();
        child_scope.push(name);
        self.collect(&decl.decl_li, &child_scope)?;
      }
    }
    Ok(())
  }

  fn check(&mut self, decl_li: &[Decl<'a>], scope: &[&'a str]) -> Result<()> {
    for decl in decl_li {
      match decl {
        Decl::Message(decl) => {
          let owner = self.index[&join_path(scope, decl.name)];
          self.check_field_li(&decl.field_li, owner)?;
          let mut child_scope = scope.to_vec();
          child_scope.push(decl.name);
          self.check(&decl.decl_li, &child_scope)?;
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
    for field in field_li {
      if !name_li.insert(field.name) {
        return Err(self.err(
          ErrorKind::DuplicateName {
            name: field.name.to_string(),
          },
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
    for value in &decl.value_li {
      if !name_li.insert(value.name) {
        return Err(self.err(
          ErrorKind::DuplicateName {
            name: value.name.to_string(),
          },
          value.span,
        ));
      }
      if value.value < i32::MIN as i64 || value.value > i32::MAX as i64 {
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
    let owner_path = &self.name_li[owner as usize];
    let scope_li: Vec<&str> = owner_path.split('.').collect();
    if path.is_empty() {
      return None;
    }
    for depth in (0..=scope_li.len()).rev() {
      let mut candidate = scope_li[..depth].join(".");
      if !candidate.is_empty() {
        candidate.push('.');
      }
      candidate.push_str(path);
      if let Some(&target) = self.index.get(&candidate) {
        return Some(target);
      }
    }
    None
  }

  fn detect_cycle(&self) -> Result<()> {
    let mut color = vec![Color::White; self.name_li.len()];
    let mut stack: SmallVec<[u32; 16]> = SmallVec::new();
    for &node in &self.node_li {
      if color[node as usize] == Color::White
        && let Some((cycle, span)) = self.dfs(node, &mut color, &mut stack)
      {
        let path = cycle
          .iter()
          .map(|id| self.name_li[*id as usize].as_str())
          .collect::<Vec<_>>()
          .join(" -> ");
        return Err(self.err(ErrorKind::ValueCycle { path }, span));
      }
    }
    Ok(())
  }

  fn dfs(
    &self,
    node: u32,
    color: &mut [Color],
    stack: &mut SmallVec<[u32; 16]>,
  ) -> Option<(Vec<u32>, Span)> {
    color[node as usize] = Color::Gray;
    stack.push(node);

    for edge in &self.edge_li[node as usize] {
      match color[edge.target as usize] {
        Color::White => {
          if let Some(found) = self.dfs(edge.target, color, stack) {
            return Some(found);
          }
        }
        Color::Gray => {
          if let Some(pos) = stack.iter().position(|&candidate| candidate == edge.target) {
            let mut cycle = stack[pos..].to_vec();
            cycle.push(edge.target);
            return Some((cycle, edge.span));
          }
        }
        Color::Black => {}
      }
    }

    stack.pop();
    color[node as usize] = Color::Black;
    None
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
