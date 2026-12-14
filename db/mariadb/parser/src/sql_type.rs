//! MariaDB type spelling to shared [`TypeName`] lowering.

use anydb_base::SqlType;
use anydb_sql_dialect::MAX_VECTOR_DIM;
use anydb_sql_ir::{Error as IrError, Result as IrResult, TypeMod, TypeName};

use crate::{lexer::TokenKind, stmt::Parser};

/// How a parenthesised type argument is interpreted.
#[derive(Clone, Copy)]
enum ModKind {
  /// No argument.
  None,
  /// Integer display width, ignored.
  Int,
  /// Decimal precision and scale.
  Decimal,
  /// Fixed or maximum length.
  Length,
  /// Fractional seconds precision.
  Temporal,
  /// `ENUM` member list.
  EnumMember,
  /// `SET` member list, bounded by its 64-bit mask.
  SetMember,
  /// `VECTOR(N)` dimension.
  VectorDim,
  /// Parenthesised list that is parsed but not modelled.
  Ignored,
}

/// Parses one column type including its modifiers and suffixes.
pub(crate) fn parse_type(parser: &mut Parser<'_>) -> IrResult<TypeName> {
  let token = parser.peek();
  if token.kind != TokenKind::Word {
    return parser.error("expected type name");
  }
  parser.advance();
  let word = token.text;
  let (sql_type, base, kind) = classify(word)?;
  let mut typmod = TypeMod::None;
  if parser.at_symbol("(") {
    typmod = parse_modifier(parser, kind)?;
  }
  let unsigned = parse_suffix(parser)?;
  let mut name = base.to_owned();
  let sql_type = if unsigned {
    name.push_str(" unsigned");
    unsigned_type(sql_type)
  } else {
    sql_type
  };
  Ok(TypeName::named(sql_type, name).with_typmod(typmod))
}

/// Maps a type word to its scalar type, canonical name and modifier kind.
fn classify(word: &str) -> IrResult<(SqlType, &'static str, ModKind)> {
  let lower = word.to_ascii_lowercase();
  let entry = match lower.as_str() {
    "bool" | "boolean" => (SqlType::Bool, "bool", ModKind::None),
    "tinyint" => (SqlType::Int1, "tinyint", ModKind::Int),
    "smallint" => (SqlType::Int2, "smallint", ModKind::Int),
    // `MEDIUMINT` keeps its own base name so the runtime can recover the
    // 24-bit range through `MariaDbInt::from_name`.
    "mediumint" => (SqlType::Int4, "mediumint", ModKind::Int),
    "int" | "integer" => (SqlType::Int4, "int", ModKind::Int),
    "bigint" => (SqlType::Int8, "bigint", ModKind::Int),
    "serial" => (SqlType::Uint8, "bigint", ModKind::Int),
    // `CAST(... AS UNSIGNED)` and `CAST(... AS SIGNED)` name the 64-bit
    // integer domains directly rather than spelling a base type.
    "unsigned" => (SqlType::Uint8, "bigint", ModKind::None),
    "signed" => (SqlType::Int8, "bigint", ModKind::None),
    "decimal" | "numeric" | "dec" | "fixed" => (SqlType::Numeric, "decimal", ModKind::Decimal),
    "float" => (SqlType::Float4, "float", ModKind::Ignored),
    "double" | "real" => (SqlType::Float8, "double", ModKind::Ignored),
    "char" | "character" | "nchar" => (SqlType::Char, "char", ModKind::Length),
    "varchar" | "nvarchar" => (SqlType::Varchar, "varchar", ModKind::Length),
    "tinytext" | "text" | "mediumtext" | "longtext" => (SqlType::Text, "text", ModKind::Length),
    "binary" | "varbinary" => (SqlType::Bytea, "varbinary", ModKind::Length),
    "tinyblob" | "blob" | "mediumblob" | "longblob" => (SqlType::Blob, "blob", ModKind::None),
    "date" => (SqlType::Date, "date", ModKind::None),
    "time" => (SqlType::Time, "time", ModKind::Temporal),
    "datetime" => (SqlType::Timestamp, "datetime", ModKind::Temporal),
    "timestamp" => (SqlType::TimestampTz, "timestamp", ModKind::Temporal),
    "year" => (SqlType::Year, "year", ModKind::None),
    "json" => (SqlType::Json, "json", ModKind::None),
    "uuid" => (SqlType::Uuid, "uuid", ModKind::None),
    "bit" => (SqlType::Bit, "bit", ModKind::Length),
    "vector" => (SqlType::Vector, "vector", ModKind::VectorDim),
    "enum" => (SqlType::Text, "enum", ModKind::EnumMember),
    "set" => (SqlType::Set64, "set", ModKind::SetMember),
    other => {
      return Err(IrError::Unsupported(format!("MariaDB type {other}").into()));
    }
  };
  Ok(entry)
}

/// Parses a parenthesised type modifier.
fn parse_modifier(parser: &mut Parser<'_>, kind: ModKind) -> IrResult<TypeMod> {
  parser.expect_symbol("(")?;
  let typmod = match kind {
    ModKind::Decimal => {
      let precision = parser.integer()?;
      let mut scale = 0i16;
      if parser.eat_symbol(",") {
        let raw = parser.integer()?;
        scale = i16::try_from(raw).map_err(|_| IrError::InvalidLiteral(format!("scale {raw}")))?;
      }
      parser.expect_symbol(")")?;
      let precision = u16::try_from(precision)
        .map_err(|_| IrError::InvalidLiteral(format!("precision {precision}")))?;
      TypeMod::PrecisionScale { precision, scale }
    }
    ModKind::Length => {
      let raw = parser.integer()?;
      parser.expect_symbol(")")?;
      let len = u32::try_from(raw).map_err(|_| IrError::InvalidLiteral(format!("length {raw}")))?;
      TypeMod::Length(len)
    }
    ModKind::Temporal => {
      let raw = parser.integer()?;
      parser.expect_symbol(")")?;
      let fsp =
        u8::try_from(raw).map_err(|_| IrError::InvalidLiteral(format!("precision {raw}")))?;
      if fsp > 6 {
        return Err(IrError::InvalidLiteral(format!(
          "fractional seconds precision {fsp}"
        )));
      }
      TypeMod::Length(u32::from(fsp))
    }
    ModKind::VectorDim => {
      let raw = parser.integer()?;
      parser.expect_symbol(")")?;
      let dim =
        u32::try_from(raw).map_err(|_| IrError::InvalidLiteral(format!("dimension {raw}")))?;
      if !(1..=MAX_VECTOR_DIM).contains(&dim) {
        return Err(IrError::InvalidLiteral(format!("vector dimension {dim}")));
      }
      TypeMod::Length(dim)
    }
    ModKind::EnumMember | ModKind::SetMember => {
      let mut member_li = Vec::new();
      while !parser.at_symbol(")") {
        if parser.at_eof() {
          return parser.error("unterminated member list");
        }
        member_li.push(parser.string()?.into());
        if !parser.eat_symbol(",") {
          break;
        }
      }
      parser.expect_symbol(")")?;
      if member_li.is_empty() {
        return Err(IrError::InvalidLiteral(String::from("empty member list")));
      }
      if matches!(kind, ModKind::SetMember) && member_li.len() > 64 {
        return Err(IrError::InvalidLiteral(String::from(
          "SET has more than 64 members",
        )));
      }
      ensure_unique_member_li(&member_li)?;
      TypeMod::MemberList(member_li)
    }
    ModKind::None | ModKind::Int | ModKind::Ignored => {
      skip_until_close(parser)?;
      TypeMod::None
    }
  };
  Ok(typmod)
}

/// Rejects member labels that duplicate an earlier label ignoring ASCII case.
fn ensure_unique_member_li<T: AsRef<str>>(member_li: &[T]) -> IrResult<()> {
  for (index, member) in member_li.iter().enumerate() {
    if member_li[..index]
      .iter()
      .any(|prev| prev.as_ref().eq_ignore_ascii_case(member.as_ref()))
    {
      return Err(IrError::InvalidLiteral(String::from(
        "duplicate member label",
      )));
    }
  }
  Ok(())
}

/// Consumes tokens through the matching closing parenthesis.
fn skip_until_close(parser: &mut Parser<'_>) -> IrResult<()> {
  let mut depth = 1u32;
  while depth > 0 {
    if parser.at_eof() {
      return parser.error("unterminated type modifier");
    }
    if parser.eat_symbol("(") {
      depth += 1;
    } else if parser.eat_symbol(")") {
      depth -= 1;
    } else {
      parser.advance();
    }
  }
  Ok(())
}

/// Consumes type suffixes and returns whether the type is unsigned.
fn parse_suffix(parser: &mut Parser<'_>) -> IrResult<bool> {
  let mut unsigned = false;
  loop {
    if parser.eat_word("UNSIGNED") || parser.eat_word("ZEROFILL") {
      unsigned = true;
      continue;
    }
    if parser.eat_word("SIGNED") || parser.eat_word("BINARY") {
      continue;
    }
    if parser.eat_word("CHARACTER") {
      parser.expect_word("SET")?;
      let _ = parser.ident()?;
      continue;
    }
    if parser.eat_word("CHARSET") {
      let _ = parser.ident()?;
      continue;
    }
    if parser.eat_word("COLLATE") {
      let _ = parser.ident()?;
      continue;
    }
    if parser.eat_word("PRECISION") {
      continue;
    }
    break;
  }
  Ok(unsigned)
}

/// Maps a signed integer scalar type to its unsigned counterpart.
fn unsigned_type(sql_type: SqlType) -> SqlType {
  match sql_type {
    SqlType::Int1 => SqlType::Uint1,
    SqlType::Int2 => SqlType::Uint2,
    SqlType::Int4 => SqlType::Uint4,
    SqlType::Int8 => SqlType::Uint8,
    other => other,
  }
}
