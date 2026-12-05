//! Semantic validation of a parsed schema.

use anydb_fory::to_snake_case;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  ast::{Decl, EnumDecl, FdlFile, Field, Scalar, Span, TypeExpr},
  error::{Error, ErrorKind, Result},
  render::{is_reserved_decl_name, is_reserved_module_name, pascal_case, rust_ident},
  resolve::resolve_path,
};

/// Fory reserves field tags at or above this bound.
const TAG_LIMIT: i64 = 1 << 29;

pub(crate) fn validate(file: &FdlFile<'_>) -> Result<()> {
  let mut checker = Checker::new(file.source());
  checker.collect(&file.decl_li, &mut Vec::new())?;
  checker.check(&file.decl_li, &mut Vec::new())?;
  checker.detect_cycle()?;
  // Union-typed values are recorded during the single type walk but reported
  // only after cycle detection so a real value cycle keeps precedence.
  if let Some(err) = checker.union_err {
    return Err(err);
  }
  Ok(())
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
  union_err: Option<Error>,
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
      union_err: None,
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
      // Structs, enums and modules share the Rust type namespace, so a type and
      // a sibling child module may not carry the same generated name.
      if module_name_set.contains(&rust_name) || !type_name_set.insert(rust_name.clone()) {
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
        let module_name = rust_ident(&to_snake_case(name));
        if is_reserved_module_name(&module_name) {
          return Err(self.err(ErrorKind::ReservedRustName { name: module_name }, span));
        }
        // A child module is only emitted when the message nests declarations,
        // and that is when its name can collide with a type in this scope.
        if !decl.decl_li.is_empty() {
          if type_name_set.contains(&module_name) {
            return Err(self.err(ErrorKind::DuplicateRustName { name: module_name }, span));
          }
          module_name_set.insert(module_name);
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
          self.check_field_li(&decl.field_li, owner, false)?;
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
          self.check_field_li(&decl.case_li, owner, true)?;
        }
      }
    }
    Ok(())
  }

  fn check_field_li(&mut self, field_li: &[Field<'a>], owner: u32, is_union: bool) -> Result<()> {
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
      // Union variants and enum values are rendered in PascalCase, while
      // message fields use snake_case.
      let rust_name = if is_union {
        rust_ident(&pascal_case(field.name))
      } else {
        rust_ident(&to_snake_case(field.name))
      };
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

      if field.reference && matches!(field.ty, TypeExpr::List(_) | TypeExpr::Map(..)) {
        return Err(self.err(
          ErrorKind::RefPositionUnsupported {
            name: field.name.to_string(),
          },
          field.type_span,
        ));
      }
      let direct = self.check_type(&field.ty, owner, field.name, field.type_span)?;

      if !field.reference
        && let Some(target) = direct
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

  /// Validates one type expression and records the direct named target.
  ///
  /// A named union is recorded as an error but only reported after cycle
  /// detection; collections yield no direct target because they break value
  /// cycles on their own.
  fn check_type(
    &mut self,
    ty: &TypeExpr<'a>,
    owner: u32,
    name: &str,
    span: Span,
  ) -> Result<Option<u32>> {
    match ty {
      TypeExpr::Scalar(_) => Ok(None),
      TypeExpr::Named(path) => {
        let Some(target) = self.resolve(owner, path) else {
          return Err(self.err(
            ErrorKind::UndefinedType {
              name: path.to_string(),
            },
            span,
          ));
        };
        if self.kind_li[target as usize] == DeclKind::Union && self.union_err.is_none() {
          self.union_err = Some(self.err(
            ErrorKind::UnionFieldUnsupported {
              name: name.to_string(),
              union: path.to_string(),
            },
            span,
          ));
        }
        Ok(Some(target))
      }
      TypeExpr::List(list) => {
        if list.reference {
          return Err(self.err(
            ErrorKind::RefPositionUnsupported {
              name: name.to_string(),
            },
            list.elem_span,
          ));
        }
        self.check_type(&list.elem, owner, name, list.elem_span)?;
        Ok(None)
      }
      TypeExpr::Map(map) => {
        if map.value_reference {
          return Err(self.err(
            ErrorKind::RefPositionUnsupported {
              name: name.to_string(),
            },
            map.value_span,
          ));
        }
        if !map_key_supported(&map.key) {
          return Err(self.err(
            ErrorKind::MapKeyUnsupported {
              kind: map_key_desc(&map.key),
            },
            map.key_span,
          ));
        }
        self.check_type(&map.key, owner, name, map.key_span)?;
        self.check_type(&map.value, owner, name, map.value_span)?;
        Ok(None)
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
    resolve_path(&self.name_li[owner as usize], path, |candidate| {
      self.index.get(candidate).copied()
    })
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
