//! Deterministic FDL-to-Rust identifier normalization.

use anydb_fory::to_snake_case;
use phf::{Set, phf_set};

/// Rust keywords that must be escaped with a trailing underscore.
static KEYWORD_SET: Set<&'static str> = phf_set! {
  "_", "abstract", "as", "async", "await", "become", "box", "break", "const", "continue",
  "crate", "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if",
  "impl", "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv",
  "pub", "ref", "return", "self", "Self", "static", "struct", "super", "trait", "true", "try",
  "type", "typeof", "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
};

/// Declaration names reserved by the generated module preamble: user types
/// would shadow the imports, prelude types, and `Result` variants the
/// generated code relies on.
static RESERVED_DECL_SET: Set<&'static str> = phf_set! {
  "FdlBytes", "ForyDeclKind", "ForyFieldMeta", "ForySchemaMeta", "DecodeContext",
  "EncodeContext", "ForyDecode", "ForyEncode", "ForyTypeDef", "Result", "Ok", "Err",
  "TypeDef", "FieldDef", "ForyType", "Error", "Uuid", "Timestamp", "SqlDecimal", "Value",
  "BTreeMap", "Option", "Vec", "Box", "String",
};

/// Module names reserved because the generated code imports a module of the
/// same name, or because a Rust primitive type lives in the same namespace and
/// a child module must not shadow it.
static RESERVED_MODULE_SET: Set<&'static str> = phf_set! {
  "type_id", "std", "core", "alloc", "anydb_fory", "anydb_fdl", "anydb_base", "uuid",
  "jiff", "sonic_rs",
  "bool", "char", "str", "i8", "i16", "i32", "i64", "i128", "isize", "u8", "u16",
  "u32", "u64", "u128", "usize", "f32", "f64",
};

/// Converts an identifier to PascalCase and prefixes a leading digit.
pub(crate) fn pascal_case(name: &str) -> String {
  let snake = to_snake_case(name);
  let mut out = String::with_capacity(name.len());
  let mut upper = true;
  for ch in snake.chars() {
    if ch == '_' {
      upper = true;
    } else if upper {
      out.push(ch.to_ascii_uppercase());
      upper = false;
    } else {
      out.push(ch);
    }
  }
  if out.is_empty() {
    return String::from("_");
  }
  if out.starts_with(|ch: char| ch.is_ascii_digit()) {
    out.insert(0, '_');
  }
  out
}

/// Escapes a Rust keyword with a trailing underscore.
pub(crate) fn rust_ident(name: &str) -> String {
  if KEYWORD_SET.contains(name) {
    format!("{name}_")
  } else {
    name.to_string()
  }
}

/// Whether a declaration name collides with a generated Rust name.
pub(crate) fn is_reserved_decl_name(name: &str) -> bool {
  RESERVED_DECL_SET.contains(name)
}

/// Whether a generated child module name collides with an imported module.
pub(crate) fn is_reserved_module_name(name: &str) -> bool {
  RESERVED_MODULE_SET.contains(name)
}
