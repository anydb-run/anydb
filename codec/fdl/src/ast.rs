//! Schema AST shared by the parser, validator and Rust renderer.
//!
//! Simple identifiers borrow directly from the source text. Dotted paths are
//! stored in a thread-local [`LocalHipStr`] so short paths stay inline and long
//! paths allocate once.

use hipstr::LocalHipStr;

use crate::{check::validate, error::Result, parse::parse as parse_src, render::render_rust};

/// One-based source location of a token or declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Span {
  /// One-based line number.
  pub line: u32,
  /// One-based character column.
  pub col: u32,
}

/// Parsed `.fdl` file.
#[derive(Debug, Clone)]
pub struct FdlFile<'a> {
  /// Optional `package` declaration.
  pub package: Option<Package<'a>>,
  /// `import` declarations in source order.
  pub import_li: Vec<Import<'a>>,
  /// File-level `option` declarations.
  pub option_li: Vec<OptionDecl<'a>>,
  /// Top-level message, enum and union declarations.
  pub decl_li: Vec<Decl<'a>>,
  pub(crate) source: &'a str,
}

impl<'a> FdlFile<'a> {
  /// Parses `src` without running semantic validation.
  pub fn parse(src: &'a str) -> Result<Self> {
    parse_src(src)
  }

  /// Original source text.
  pub fn source(&self) -> &'a str {
    self.source
  }

  /// Validates tags, enum values, type references and value cycles.
  pub fn validate(&self) -> Result<()> {
    validate(self)
  }

  /// Renders this schema as a self-contained Rust model.
  pub fn render_rust(&self) -> Result<String> {
    render_rust(self)
  }
}

/// `package com.example.models alias models_v1;`
#[derive(Debug, Clone)]
pub struct Package<'a> {
  /// Normalized dotted package path.
  pub path: LocalHipStr<'a>,
  /// Optional package alias.
  pub alias: Option<&'a str>,
  /// Location of the `package` keyword.
  pub span: Span,
}

/// `import "common/types.fdl";`
#[derive(Debug, Clone)]
pub struct Import<'a> {
  /// Raw path between the quotes.
  pub path: &'a str,
  /// Location of the opening quote.
  pub span: Span,
}

/// File-level `option name = value;`.
#[derive(Debug, Clone)]
pub struct OptionDecl<'a> {
  /// Normalized dotted option name.
  pub name: LocalHipStr<'a>,
  /// Option value.
  pub value: OptionValue<'a>,
  /// Location of the option name.
  pub span: Span,
  /// Location of the option value.
  pub value_span: Span,
}

/// Literal value accepted by options and field options.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OptionValue<'a> {
  /// Quoted string with escapes left untouched.
  Str(&'a str),
  /// Signed decimal integer.
  Int(i64),
  /// `true` or `false`.
  Bool(bool),
  /// Bare identifier.
  Ident(&'a str),
}

impl OptionValue<'_> {
  pub(crate) fn describe(self) -> String {
    match self {
      Self::Str(value) => format!("string \"{value}\""),
      Self::Int(value) => format!("integer `{value}`"),
      Self::Bool(value) => format!("boolean `{value}`"),
      Self::Ident(value) => format!("identifier `{value}`"),
    }
  }
}

/// Numeric type id from `message User [id = 101]`.
#[derive(Debug, Clone, Copy)]
pub struct TypeId {
  /// Declared id, kept signed so validation can report negative ids.
  pub value: i64,
  /// Location of the id value.
  pub span: Span,
}

/// One top-level or nested type declaration.
#[derive(Debug, Clone)]
pub enum Decl<'a> {
  /// Message declaration.
  Message(Message<'a>),
  /// Enum declaration.
  Enum(EnumDecl<'a>),
  /// Tagged union declaration.
  Union(Union<'a>),
}

impl<'a> Decl<'a> {
  /// Declared name.
  pub fn name(&self) -> &'a str {
    match self {
      Self::Message(decl) => decl.name,
      Self::Enum(decl) => decl.name,
      Self::Union(decl) => decl.name,
    }
  }

  /// Location of the declared name.
  pub fn name_span(&self) -> Span {
    match self {
      Self::Message(decl) => decl.name_span,
      Self::Enum(decl) => decl.name_span,
      Self::Union(decl) => decl.name_span,
    }
  }

  /// Location of the declaration keyword.
  pub fn span(&self) -> Span {
    match self {
      Self::Message(decl) => decl.span,
      Self::Enum(decl) => decl.span,
      Self::Union(decl) => decl.span,
    }
  }

  /// Optional numeric type id.
  pub fn id(&self) -> Option<TypeId> {
    match self {
      Self::Message(decl) => decl.id,
      Self::Enum(decl) => decl.id,
      Self::Union(decl) => decl.id,
    }
  }

  /// Declarations nested inside a message; empty for enums and unions.
  pub fn decl_li(&self) -> &[Self] {
    match self {
      Self::Message(decl) => &decl.decl_li,
      Self::Enum(_) | Self::Union(_) => &[],
    }
  }
}

/// `message User [id = 101] { ... }`.
#[derive(Debug, Clone)]
pub struct Message<'a> {
  /// Message name.
  pub name: &'a str,
  /// Optional numeric type id.
  pub id: Option<TypeId>,
  /// Options from the `[...]` clause.
  pub option_li: Vec<TypeOption<'a>>,
  /// Declared fields.
  pub field_li: Vec<Field<'a>>,
  /// Nested message, enum and union declarations.
  pub decl_li: Vec<Decl<'a>>,
  /// Location of the `message` keyword.
  pub span: Span,
  /// Location of the message name.
  pub name_span: Span,
}

/// `enum Status [id = 100] { PENDING = 0; }`.
#[derive(Debug, Clone)]
pub struct EnumDecl<'a> {
  /// Enum name.
  pub name: &'a str,
  /// Optional numeric type id.
  pub id: Option<TypeId>,
  /// Options from the `[...]` clause.
  pub option_li: Vec<TypeOption<'a>>,
  /// Enum values.
  pub value_li: Vec<EnumValue<'a>>,
  /// Location of the `enum` keyword.
  pub span: Span,
  /// Location of the enum name.
  pub name_span: Span,
}

/// One `NAME = 0;` enum entry.
#[derive(Debug, Clone)]
pub struct EnumValue<'a> {
  /// Value name.
  pub name: &'a str,
  /// Signed numeric value.
  pub value: i64,
  /// Location of the value name.
  pub span: Span,
  /// Location of the numeric value.
  pub value_span: Span,
}

/// `union Animal [id = 106] { Dog dog = 1; }`.
#[derive(Debug, Clone)]
pub struct Union<'a> {
  /// Union name.
  pub name: &'a str,
  /// Optional numeric type id.
  pub id: Option<TypeId>,
  /// Options from the `[...]` clause.
  pub option_li: Vec<TypeOption<'a>>,
  /// Union cases, modelled as fields to share tag and type handling.
  pub case_li: Vec<Field<'a>>,
  /// Location of the `union` keyword.
  pub span: Span,
  /// Location of the union name.
  pub name_span: Span,
}

/// One message field or union case.
#[derive(Debug, Clone)]
pub struct Field<'a> {
  /// Field name.
  pub name: &'a str,
  /// Field type.
  pub ty: TypeExpr<'a>,
  /// Numeric tag id, `-1` when no tag was written.
  pub tag: i64,
  /// `optional` modifier.
  pub optional: bool,
  /// `ref` modifier enabling owned indirection.
  pub reference: bool,
  /// Post-tag options such as `[packed = true]`.
  pub option_li: Vec<TypeOption<'a>>,
  /// Location of the start of the field.
  pub span: Span,
  /// Location of the field name.
  pub name_span: Span,
  /// Location of the tag id.
  pub tag_span: Span,
  /// Location where the type starts.
  pub type_span: Span,
}

/// Type expression of a field.
#[derive(Debug, Clone, PartialEq)]
pub enum TypeExpr<'a> {
  /// Built-in scalar.
  Scalar(Scalar),
  /// Named message, enum or union; normalized dotted path.
  Named(LocalHipStr<'a>),
  /// `list<T>` or a `repeated` field.
  List(Box<ListType<'a>>),
  /// `map<K, V>`.
  Map(Box<MapType<'a>>),
}

/// Scalar types accepted by the Fory IDL grammar.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scalar {
  /// Boolean.
  Bool,
  /// Signed 8-bit integer.
  I8,
  /// Unsigned 8-bit integer.
  U8,
  /// Signed 16-bit integer.
  I16,
  /// Unsigned 16-bit integer.
  U16,
  /// Signed 32-bit integer.
  I32,
  /// Unsigned 32-bit integer.
  U32,
  /// Signed 64-bit integer.
  I64,
  /// Unsigned 64-bit integer.
  U64,
  /// Signed 128-bit integer.
  I128,
  /// Unsigned 128-bit integer.
  U128,
  /// 32-bit float.
  F32,
  /// 64-bit float.
  F64,
  /// UTF-8 text.
  Text,
  /// Byte sequence.
  Bytes,
  /// 128-bit UUID.
  Uuid,
  /// Timestamp.
  Timestamp,
  /// Arbitrary-precision decimal.
  Decimal,
  /// JSON text.
  Json,
  /// JSON binary.
  Jsonb,
}

/// `list<T>` including element modifiers.
#[derive(Debug, Clone, PartialEq)]
pub struct ListType<'a> {
  /// Element type.
  pub elem: Box<TypeExpr<'a>>,
  /// Element is nullable.
  pub optional: bool,
  /// Element is reference tracked.
  pub reference: bool,
  /// Location of the element type.
  pub elem_span: Span,
  /// Location of the `list` keyword.
  pub span: Span,
}

/// `map<K, V>` including value modifiers.
#[derive(Debug, Clone, PartialEq)]
pub struct MapType<'a> {
  /// Key type.
  pub key: Box<TypeExpr<'a>>,
  /// Value type.
  pub value: Box<TypeExpr<'a>>,
  /// Value is nullable.
  pub value_optional: bool,
  /// Value is reference tracked.
  pub value_reference: bool,
  /// Location of the key type.
  pub key_span: Span,
  /// Location of the value type.
  pub value_span: Span,
  /// Location of the `map` keyword.
  pub span: Span,
}

/// One `name = value` entry from a declaration or field `[...]` clause.
#[derive(Debug, Clone)]
pub struct TypeOption<'a> {
  /// Option name.
  pub name: LocalHipStr<'a>,
  /// Option value.
  pub value: OptionValue<'a>,
  /// Location of the option name.
  pub span: Span,
  /// Location of the option value.
  pub value_span: Span,
}
