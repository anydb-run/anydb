//! Recursive-descent parser over the [`Lexer`] token stream.
//!
//! The parser supports the Apache Fory IDL surface only: `package`, `import`,
//! `option`, `message`, `enum`, `union`, field modifiers, `list<T>`, `map<K, V>`
//! and declaration or field options. It never introduces SQL keywords.

use core::mem;

use hipstr::LocalHipStr;
use phf::{Map, phf_map};

use crate::{
  ast::{
    Decl, EnumDecl, EnumValue, FdlFile, Field, Import, ListType, MapType, Message, OptionDecl,
    OptionValue, Package, Scalar, Span, TypeExpr, TypeId, TypeOption, Union,
  },
  error::{Error, ErrorKind, Result},
  lex::{Lexer, Punct, Token, TokenKind},
};

/// Scalar spellings accepted by the Fory IDL grammar.
static SCALAR_BY_NAME: Map<&'static str, Scalar> = phf_map! {
  "bool" => Scalar::Bool,
  "i8" => Scalar::I8,
  "int8" => Scalar::I8,
  "u8" => Scalar::U8,
  "uint8" => Scalar::U8,
  "i16" => Scalar::I16,
  "int16" => Scalar::I16,
  "u16" => Scalar::U16,
  "uint16" => Scalar::U16,
  "i32" => Scalar::I32,
  "int32" => Scalar::I32,
  "u32" => Scalar::U32,
  "uint32" => Scalar::U32,
  "i64" => Scalar::I64,
  "int64" => Scalar::I64,
  "u64" => Scalar::U64,
  "uint64" => Scalar::U64,
  "i128" => Scalar::I128,
  "int128" => Scalar::I128,
  "u128" => Scalar::U128,
  "uint128" => Scalar::U128,
  "f32" => Scalar::F32,
  "float32" => Scalar::F32,
  "f64" => Scalar::F64,
  "float64" => Scalar::F64,
  "string" => Scalar::Text,
  "bytes" => Scalar::Bytes,
  "binary" => Scalar::Bytes,
  "uuid" => Scalar::Uuid,
  "timestamp" => Scalar::Timestamp,
  "numeric" => Scalar::Decimal,
  "decimal" => Scalar::Decimal,
  "json" => Scalar::Json,
  "jsonb" => Scalar::Jsonb,
};

/// Declaration options and the optional `id` they declare.
type DeclOption<'a> = (Vec<TypeOption<'a>>, Option<TypeId>);

/// Maximum recursive nesting accepted by the parser.
const MAX_NESTING_DEPTH: u32 = 128;

/// Parses a complete `.fdl` source string.
pub(crate) fn parse(src: &str) -> Result<FdlFile<'_>> {
  Parser::new(src)?.parse_file()
}

struct Parser<'a> {
  src: &'a str,
  lex: Lexer<'a>,
  cur: Token<'a>,
  depth: u32,
}

impl<'a> Parser<'a> {
  fn new(src: &'a str) -> Result<Self> {
    let mut lex = Lexer::new(src);
    let cur = lex.next_token()?;
    Ok(Self {
      src,
      lex,
      cur,
      depth: 0,
    })
  }

  fn too_deep(&self) -> Error {
    Error::new(
      ErrorKind::NestingTooDeep(MAX_NESTING_DEPTH as usize),
      self.cur.span,
      self.src,
    )
  }

  fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    self.depth += 1;
    if self.depth > MAX_NESTING_DEPTH {
      self.depth -= 1;
      return Err(self.too_deep());
    }
    let result = parse(self);
    self.depth -= 1;
    result
  }

  fn bump(&mut self) -> Result<Token<'a>> {
    let next = self.lex.next_token()?;
    Ok(mem::replace(&mut self.cur, next))
  }

  fn unexpected(&self, expected: &'static str) -> Error {
    Error::new(
      ErrorKind::UnexpectedToken {
        expected,
        found: self.cur.kind.describe(),
      },
      self.cur.span,
      self.src,
    )
  }

  fn expect_punct(&mut self, want: Punct, expected: &'static str) -> Result<Token<'a>> {
    if self.cur.kind == TokenKind::Punct(want) {
      self.bump()
    } else {
      Err(self.unexpected(expected))
    }
  }

  fn eat_punct(&mut self, want: Punct) -> Result<bool> {
    if self.cur.kind == TokenKind::Punct(want) {
      self.bump()?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  fn eat_keyword(&mut self, keyword: &str) -> Result<bool> {
    if self.cur.kind == TokenKind::Ident(keyword) {
      self.bump()?;
      Ok(true)
    } else {
      Ok(false)
    }
  }

  fn take_ident(&mut self) -> Result<(&'a str, Span)> {
    if let TokenKind::Ident(name) = self.cur.kind {
      let span = self.cur.span;
      self.bump()?;
      Ok((name, span))
    } else {
      Err(self.unexpected("an identifier"))
    }
  }

  fn parse_path(&mut self) -> Result<(LocalHipStr<'a>, Span)> {
    let (first, first_span) = self.take_ident()?;
    if self.cur.kind != TokenKind::Punct(Punct::Dot) {
      return Ok((LocalHipStr::borrowed(first), first_span));
    }
    let mut path = String::from(first);
    while self.cur.kind == TokenKind::Punct(Punct::Dot) {
      self.bump()?;
      let (segment, _) = self.take_ident()?;
      path.push('.');
      path.push_str(segment);
    }
    Ok((LocalHipStr::from(path), first_span))
  }

  fn parse_file(mut self) -> Result<FdlFile<'a>> {
    let mut file = FdlFile {
      package: None,
      import_li: Vec::new(),
      option_li: Vec::new(),
      decl_li: Vec::new(),
      source: self.src,
    };
    while self.cur.kind != TokenKind::Eof {
      match self.cur.kind {
        TokenKind::Ident("package") => {
          if file.package.is_some() {
            return Err(Error::new(
              ErrorKind::DuplicatePackage,
              self.cur.span,
              self.src,
            ));
          }
          file.package = Some(self.parse_package()?);
        }
        TokenKind::Ident("import") => file.import_li.push(self.parse_import()?),
        TokenKind::Ident("option") => file.option_li.push(self.parse_option()?),
        TokenKind::Ident("message") => file.decl_li.push(Decl::Message(self.parse_message()?)),
        TokenKind::Ident("enum") => file.decl_li.push(Decl::Enum(self.parse_enum()?)),
        TokenKind::Ident("union") => file.decl_li.push(Decl::Union(self.parse_union()?)),
        TokenKind::Punct(Punct::Semi) => {
          self.bump()?;
        }
        _ => return Err(self.unexpected("package, import, option, message, enum or union")),
      }
    }
    Ok(file)
  }

  fn parse_package(&mut self) -> Result<Package<'a>> {
    let span = self.cur.span;
    self.bump()?;
    let (path, _) = self.parse_path()?;
    let alias = if self.eat_keyword("alias")? {
      Some(self.take_ident()?.0)
    } else {
      None
    };
    self.expect_punct(Punct::Semi, "`;`")?;
    Ok(Package { path, alias, span })
  }

  fn parse_import(&mut self) -> Result<Import<'a>> {
    self.bump()?;
    let span = self.cur.span;
    let path = if let TokenKind::Str(path) = self.cur.kind {
      self.bump()?;
      path
    } else {
      return Err(self.unexpected("a quoted import path"));
    };
    self.expect_punct(Punct::Semi, "`;`")?;
    Ok(Import { path, span })
  }

  fn parse_option(&mut self) -> Result<OptionDecl<'a>> {
    self.bump()?;
    let (name, name_span) = self.parse_path()?;
    self.expect_punct(Punct::Eq, "`=` in option")?;
    let value_span = self.cur.span;
    let value = self.parse_option_value()?;
    self.expect_punct(Punct::Semi, "`;`")?;
    Ok(OptionDecl {
      name,
      value,
      span: name_span,
      value_span,
    })
  }

  fn parse_option_value(&mut self) -> Result<OptionValue<'a>> {
    match self.cur.kind {
      TokenKind::Str(value) => {
        self.bump()?;
        Ok(OptionValue::Str(value))
      }
      TokenKind::Int(_) => {
        let (value, _) = self.parse_signed_int()?;
        Ok(OptionValue::Int(value))
      }
      TokenKind::Ident("true") => {
        self.bump()?;
        Ok(OptionValue::Bool(true))
      }
      TokenKind::Ident("false") => {
        self.bump()?;
        Ok(OptionValue::Bool(false))
      }
      TokenKind::Ident(value) => {
        self.bump()?;
        Ok(OptionValue::Ident(value))
      }
      TokenKind::Punct(Punct::Minus) => {
        let (value, _) = self.parse_signed_int()?;
        Ok(OptionValue::Int(value))
      }
      _ => Err(self.unexpected("an option value")),
    }
  }

  fn parse_type_option_li(&mut self) -> Result<Vec<TypeOption<'a>>> {
    if !self.eat_punct(Punct::LBracket)? {
      return Ok(Vec::new());
    }
    let mut option_li = Vec::new();
    while self.cur.kind != TokenKind::Punct(Punct::RBracket) {
      let (name, name_span) = self.take_ident()?;
      self.expect_punct(Punct::Eq, "`=` in type option")?;
      let value_span = self.cur.span;
      let value = self.parse_option_value()?;
      option_li.push(TypeOption {
        name: LocalHipStr::borrowed(name),
        value,
        span: name_span,
        value_span,
      });
      if !self.eat_punct(Punct::Comma)? {
        break;
      }
    }
    self.expect_punct(Punct::RBracket, "`]`")?;
    Ok(option_li)
  }

  fn extract_id(&self, option_li: &[TypeOption<'a>]) -> Result<Option<TypeId>> {
    let mut id = None;
    for option in option_li {
      if option.name != "id" {
        continue;
      }
      if id.is_some() {
        return Err(Error::new(
          ErrorKind::DuplicateTypeOption {
            name: "id".to_string(),
          },
          option.span,
          self.src,
        ));
      }
      if let OptionValue::Int(value) = option.value {
        id = Some(TypeId {
          value,
          span: option.value_span,
        });
        continue;
      }
      return Err(Error::new(
        ErrorKind::UnexpectedToken {
          expected: "an integer type id",
          found: option.value.describe(),
        },
        option.value_span,
        self.src,
      ));
    }
    Ok(id)
  }

  fn parse_decl_option(&mut self) -> Result<DeclOption<'a>> {
    let mut option_li = Vec::new();
    while self.cur.kind == TokenKind::Punct(Punct::LBracket) {
      option_li.extend(self.parse_type_option_li()?);
    }
    let id = self.extract_id(&option_li)?;
    Ok((option_li, id))
  }

  fn parse_message(&mut self) -> Result<Message<'a>> {
    self.nested(|parser| parser.parse_message_inner())
  }

  fn parse_message_inner(&mut self) -> Result<Message<'a>> {
    let span = self.cur.span;
    self.bump()?;
    let (name, name_span) = self.take_ident()?;
    let (mut option_li, _) = self.parse_decl_option()?;
    self.expect_punct(Punct::LBrace, "`{`")?;

    let mut field_li = Vec::new();
    let mut decl_li = Vec::new();
    while self.cur.kind != TokenKind::Punct(Punct::RBrace) {
      match self.cur.kind {
        TokenKind::Eof => return Err(self.unexpected("`}`")),
        TokenKind::Ident("message") => decl_li.push(Decl::Message(self.parse_message()?)),
        TokenKind::Ident("enum") => decl_li.push(Decl::Enum(self.parse_enum()?)),
        TokenKind::Ident("union") => decl_li.push(Decl::Union(self.parse_union()?)),
        TokenKind::Ident("reserved") => self.skip_reserved()?,
        TokenKind::Ident("option") => {
          let option = self.parse_option()?;
          option_li.push(TypeOption {
            name: option.name,
            value: option.value,
            span: option.span,
            value_span: option.value_span,
          });
        }
        TokenKind::Punct(Punct::Semi) => {
          self.bump()?;
        }
        _ => field_li.push(self.parse_field()?),
      }
    }
    self.expect_punct(Punct::RBrace, "`}`")?;
    let id = self.extract_id(&option_li)?;

    Ok(Message {
      name,
      id,
      option_li,
      field_li,
      decl_li,
      span,
      name_span,
    })
  }

  fn parse_enum(&mut self) -> Result<EnumDecl<'a>> {
    let span = self.cur.span;
    self.bump()?;
    let (name, name_span) = self.take_ident()?;
    let (option_li, id) = self.parse_decl_option()?;
    self.expect_punct(Punct::LBrace, "`{`")?;

    let mut value_li = Vec::new();
    while self.cur.kind != TokenKind::Punct(Punct::RBrace) {
      match self.cur.kind {
        TokenKind::Eof => return Err(self.unexpected("`}`")),
        TokenKind::Punct(Punct::Semi) => {
          self.bump()?;
        }
        TokenKind::Ident("reserved") => self.skip_reserved()?,
        _ => {
          let (value_name, value_span) = self.take_ident()?;
          self.expect_punct(Punct::Eq, "`=` in enum value")?;
          let (value, number_span) = self.parse_signed_int()?;
          self.expect_punct(Punct::Semi, "`;`")?;
          value_li.push(EnumValue {
            name: value_name,
            value,
            span: value_span,
            value_span: number_span,
          });
        }
      }
    }
    self.expect_punct(Punct::RBrace, "`}`")?;

    Ok(EnumDecl {
      name,
      id,
      option_li,
      value_li,
      span,
      name_span,
    })
  }

  fn parse_union(&mut self) -> Result<Union<'a>> {
    let span = self.cur.span;
    self.bump()?;
    let (name, name_span) = self.take_ident()?;
    let (option_li, id) = self.parse_decl_option()?;
    self.expect_punct(Punct::LBrace, "`{`")?;

    let mut case_li = Vec::new();
    while self.cur.kind != TokenKind::Punct(Punct::RBrace) {
      match self.cur.kind {
        TokenKind::Eof => return Err(self.unexpected("`}`")),
        TokenKind::Punct(Punct::Semi) => {
          self.bump()?;
        }
        TokenKind::Ident("reserved") => self.skip_reserved()?,
        _ => case_li.push(self.parse_field()?),
      }
    }
    self.expect_punct(Punct::RBrace, "`}`")?;

    Ok(Union {
      name,
      id,
      option_li,
      case_li,
      span,
      name_span,
    })
  }

  fn parse_field(&mut self) -> Result<Field<'a>> {
    let span = self.cur.span;
    let mut optional = false;
    let mut repeated = false;
    let mut reference = false;
    while let TokenKind::Ident(keyword) = self.cur.kind {
      match keyword {
        "optional" => optional = true,
        "repeated" => repeated = true,
        "ref" => reference = true,
        _ => break,
      }
      self.bump()?;
    }

    let (ty, type_span) = self.parse_type()?;
    let ty = if repeated {
      TypeExpr::List(Box::new(ListType {
        elem: Box::new(ty),
        optional: false,
        reference: false,
        elem_span: type_span,
        span: type_span,
      }))
    } else {
      ty
    };

    let (name, name_span) = self.take_ident()?;
    let (tag, tag_span) = self.parse_tag()?;

    let mut option_li = Vec::new();
    while self.cur.kind == TokenKind::Punct(Punct::LBracket) {
      option_li.extend(self.parse_type_option_li()?);
    }
    let mut option_id: Option<(i64, Span)> = None;
    for option in &option_li {
      if option.name != "id" {
        continue;
      }
      if option_id.is_some() {
        return Err(Error::new(
          ErrorKind::DuplicateTypeOption {
            name: "id".to_string(),
          },
          option.span,
          self.src,
        ));
      }
      let OptionValue::Int(value) = option.value else {
        return Err(Error::new(
          ErrorKind::UnexpectedToken {
            expected: "an integer field id",
            found: option.value.describe(),
          },
          option.value_span,
          self.src,
        ));
      };
      option_id = Some((value, option.value_span));
    }
    let (tag, tag_span) = match (tag, option_id) {
      (Some(_), Some((_, span))) => {
        return Err(Error::new(
          ErrorKind::DuplicateTypeOption {
            name: "id".to_string(),
          },
          span,
          self.src,
        ));
      }
      (Some(tag), None) => (tag, tag_span),
      (None, Some(id)) => id,
      (None, None) => return Err(self.unexpected("`=` followed by a tag id")),
    };
    self.expect_punct(Punct::Semi, "`;`")?;

    Ok(Field {
      name,
      ty,
      tag,
      optional,
      reference,
      option_li,
      span,
      name_span,
      tag_span,
      type_span,
    })
  }

  fn parse_tag(&mut self) -> Result<(Option<i64>, Span)> {
    if self.eat_punct(Punct::Eq)? {
      let (value, span) = self.parse_signed_int()?;
      return Ok((Some(value), span));
    }
    if self.cur.kind == TokenKind::Ident("id") {
      self.bump()?;
      self.expect_punct(Punct::Eq, "`=` after `id`")?;
      let (value, span) = self.parse_signed_int()?;
      return Ok((Some(value), span));
    }
    Ok((None, self.cur.span))
  }

  fn parse_signed_int(&mut self) -> Result<(i64, Span)> {
    let start = self.cur.span;
    let negative = self.eat_punct(Punct::Minus)?;
    if let TokenKind::Int(raw) = self.cur.kind {
      let span = self.cur.span;
      self.bump()?;
      let value = if negative {
        if raw == (i64::MAX as u64) + 1 {
          i64::MIN
        } else {
          let magnitude =
            i64::try_from(raw).map_err(|_| Error::new(ErrorKind::IntOutOfRange, span, self.src))?;
          -magnitude
        }
      } else {
        i64::try_from(raw).map_err(|_| Error::new(ErrorKind::IntOutOfRange, span, self.src))?
      };
      Ok((value, if negative { start } else { span }))
    } else {
      Err(self.unexpected("an integer"))
    }
  }

  fn parse_type(&mut self) -> Result<(TypeExpr<'a>, Span)> {
    self.nested(|parser| parser.parse_type_inner())
  }

  fn parse_type_inner(&mut self) -> Result<(TypeExpr<'a>, Span)> {
    let span = self.cur.span;
    let name = match self.cur.kind {
      TokenKind::Ident(name) => name,
      _ => return Err(self.unexpected("a field type")),
    };

    if let Some(kind) = SCALAR_BY_NAME.get(name) {
      self.bump()?;
      return Ok((TypeExpr::Scalar(*kind), span));
    }

    if name == "list" {
      self.bump()?;
      self.expect_punct(Punct::LAngle, "`<` after `list`")?;
      let (elem, optional, reference, elem_span) = self.parse_element()?;
      self.expect_punct(Punct::RAngle, "`>`")?;
      return Ok((
        TypeExpr::List(Box::new(ListType {
          elem: Box::new(elem),
          optional,
          reference,
          elem_span,
          span,
        })),
        span,
      ));
    }

    if name == "map" {
      self.bump()?;
      self.expect_punct(Punct::LAngle, "`<` after `map`")?;
      if matches!(self.cur.kind, TokenKind::Ident("optional" | "ref")) {
        return Err(self.unexpected("a map key type without modifiers"));
      }
      let (key, _, _, key_span) = self.parse_element()?;
      self.expect_punct(Punct::Comma, "`,` between map key and value")?;
      let (value, value_optional, value_reference, value_span) = self.parse_element()?;
      self.expect_punct(Punct::RAngle, "`>`")?;
      return Ok((
        TypeExpr::Map(Box::new(MapType {
          key: Box::new(key),
          value: Box::new(value),
          value_optional,
          value_reference,
          key_span,
          value_span,
          span,
        })),
        span,
      ));
    }

    let (path, path_span) = self.parse_path()?;
    Ok((TypeExpr::Named(path), path_span))
  }

  fn parse_element(&mut self) -> Result<(TypeExpr<'a>, bool, bool, Span)> {
    let mut optional = false;
    let mut reference = false;
    while let TokenKind::Ident(keyword) = self.cur.kind {
      match keyword {
        "optional" => optional = true,
        "ref" => reference = true,
        _ => break,
      }
      self.bump()?;
    }
    let type_span = self.cur.span;
    let (ty, _) = self.parse_type()?;
    Ok((ty, optional, reference, type_span))
  }

  fn skip_reserved(&mut self) -> Result<()> {
    self.bump()?;
    while self.cur.kind != TokenKind::Punct(Punct::Semi) {
      if self.cur.kind == TokenKind::Eof {
        return Err(self.unexpected("`;` after `reserved`"));
      }
      self.bump()?;
    }
    self.bump()?;
    Ok(())
  }
}
