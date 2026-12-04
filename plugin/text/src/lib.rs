//! Built-in PostgreSQL `citext`, `unaccent`, and `fuzzystrmatch` extensions for `anydb`.

#[cfg(feature = "citext")]
use core::cmp::Ordering;
#[cfg(feature = "fuzzystrmatch")]
use core::mem::swap;
#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
use core::str::from_utf8;

#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType};
#[cfg(feature = "citext")]
use anydb_plugin_spi::PluginTypeDef;
#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
use anydb_plugin_spi::{
  PgPlugin, PluginCallCtx, PluginFuncDef, PluginManifest, Result, plugin_err,
};
#[cfg(feature = "unaccent")]
use unicode_normalization::{UnicodeNormalization as _, char::is_combining_mark};

/// PostgreSQL `citext` built-in extension provider.
#[cfg(feature = "citext")]
#[derive(Debug, Clone, Copy, Default)]
pub struct CitextPlugin;

#[cfg(feature = "citext")]
impl PgPlugin for CitextPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("citext"),
      default_version: String::from("1.6"),
      comment: String::from("data type for case-insensitive character strings"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("citext"),
    }
  }

  fn type_li(&self) -> Vec<PluginTypeDef> {
    vec![PluginTypeDef {
      name: String::from("citext"),
      base_ty: SqlType::Text,
      case_insensitive: true,
      input_func: Some(String::from("citextin")),
      output_func: Some(String::from("citextout")),
    }]
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn(
        "citext_eq",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_citext_eq,
      ),
      PluginFuncDef::scalar_fn(
        "citext_ne",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_citext_ne,
      ),
      PluginFuncDef::scalar_fn(
        "citext_lt",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_citext_lt,
      ),
      PluginFuncDef::scalar_fn(
        "citext_le",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_citext_le,
      ),
      PluginFuncDef::scalar_fn(
        "citext_gt",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_citext_gt,
      ),
      PluginFuncDef::scalar_fn(
        "citext_ge",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_citext_ge,
      ),
      PluginFuncDef::scalar_fn(
        "citext_cmp",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Int4,
        fn_citext_cmp,
      ),
    ]
  }
}

/// PostgreSQL `unaccent` built-in extension provider.
#[cfg(feature = "unaccent")]
#[derive(Debug, Clone, Copy, Default)]
pub struct UnaccentPlugin;

#[cfg(feature = "unaccent")]
impl PgPlugin for UnaccentPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("unaccent"),
      default_version: String::from("1.1"),
      comment: String::from("text search dictionary that removes accents"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("unaccent"),
    }
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn("unaccent", vec![SqlType::Text], SqlType::Text, fn_unaccent),
      PluginFuncDef::scalar_fn(
        "unaccent",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_unaccent_dict,
      ),
    ]
  }
}

/// PostgreSQL `fuzzystrmatch` built-in extension provider.
#[cfg(feature = "fuzzystrmatch")]
#[derive(Debug, Clone, Copy, Default)]
pub struct FuzzyStrMatchPlugin;

#[cfg(feature = "fuzzystrmatch")]
impl PgPlugin for FuzzyStrMatchPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("fuzzystrmatch"),
      default_version: String::from("1.2"),
      comment: String::from("determine similarities and distance between strings"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("fuzzystrmatch"),
    }
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn(
        "levenshtein",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Int4,
        fn_levenshtein,
      ),
      PluginFuncDef::scalar_fn(
        "levenshtein",
        vec![
          SqlType::Text,
          SqlType::Text,
          SqlType::Int4,
          SqlType::Int4,
          SqlType::Int4,
        ],
        SqlType::Int4,
        fn_levenshtein_cost,
      ),
      PluginFuncDef::scalar_fn(
        "levenshtein_less_equal",
        vec![SqlType::Text, SqlType::Text, SqlType::Int4],
        SqlType::Int4,
        fn_levenshtein_less_equal,
      ),
      PluginFuncDef::scalar_fn("soundex", vec![SqlType::Text], SqlType::Text, fn_soundex),
      PluginFuncDef::scalar_fn(
        "difference",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Int4,
        fn_difference,
      ),
      PluginFuncDef::scalar_fn(
        "metaphone",
        vec![SqlType::Text, SqlType::Int4],
        SqlType::Text,
        fn_metaphone,
      ),
      PluginFuncDef::scalar_fn(
        "dmetaphone",
        vec![SqlType::Text],
        SqlType::Text,
        fn_dmetaphone,
      ),
      PluginFuncDef::scalar_fn(
        "dmetaphone_alt",
        vec![SqlType::Text],
        SqlType::Text,
        fn_dmetaphone_alt,
      ),
    ]
  }
}

#[cfg(any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch"))]
fn datum_str(datum: &OwnedDatum) -> Result<&str> {
  match datum {
    OwnedDatum::Text(s) => Ok(s.as_str()),
    OwnedDatum::Bytea(b) => from_utf8(b.as_slice())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid UTF-8 string")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text argument",
    )),
  }
}

#[cfg(feature = "citext")]
fn cmp_ci(a: &str, b: &str) -> Ordering {
  let mut ia = a.chars().flat_map(char::to_lowercase);
  let mut ib = b.chars().flat_map(char::to_lowercase);
  loop {
    match (ia.next(), ib.next()) {
      (Some(ca), Some(cb)) => match ca.cmp(&cb) {
        Ordering::Equal => continue,
        ord => return ord,
      },
      (None, None) => return Ordering::Equal,
      (None, Some(_)) => return Ordering::Less,
      (Some(_), None) => return Ordering::Greater,
    }
  }
}

#[cfg(feature = "citext")]
fn fn_citext_eq(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) == Ordering::Equal,
  ))
}

#[cfg(feature = "citext")]
fn fn_citext_ne(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) != Ordering::Equal,
  ))
}

#[cfg(feature = "citext")]
fn fn_citext_lt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) == Ordering::Less,
  ))
}

#[cfg(feature = "citext")]
fn fn_citext_le(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) != Ordering::Greater,
  ))
}

#[cfg(feature = "citext")]
fn fn_citext_gt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) == Ordering::Greater,
  ))
}

#[cfg(feature = "citext")]
fn fn_citext_ge(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bool(
    cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) != Ordering::Less,
  ))
}

#[cfg(feature = "citext")]
fn fn_citext_cmp(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let ord = match cmp_ci(datum_str(&args[0])?, datum_str(&args[1])?) {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  };
  Ok(OwnedDatum::Int4(ord))
}

/// Removes combining diacritics and common non-decomposing Latin marks.
#[cfg(feature = "unaccent")]
pub fn strip_accents(input: &str) -> String {
  let mut out = String::with_capacity(input.len());
  for ch in input.nfd() {
    if is_combining_mark(ch) {
      continue;
    }
    match ch {
      'ß' => out.push_str("ss"),
      'ẞ' => out.push_str("SS"),
      'æ' => out.push_str("ae"),
      'Æ' => out.push_str("AE"),
      'œ' => out.push_str("oe"),
      'Œ' => out.push_str("OE"),
      'ø' => out.push('o'),
      'Ø' => out.push('O'),
      'ł' => out.push('l'),
      'Ł' => out.push('L'),
      'đ' | 'ð' => out.push('d'),
      'Đ' | 'Ð' => out.push('D'),
      'þ' => out.push_str("th"),
      'Þ' => out.push_str("TH"),
      other => out.push(other),
    }
  }
  out
}

#[cfg(feature = "unaccent")]
fn fn_unaccent(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Text(strip_accents(datum_str(&args[0])?).into()))
}

#[cfg(feature = "unaccent")]
fn fn_unaccent_dict(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Text(strip_accents(datum_str(&args[1])?).into()))
}

#[cfg(feature = "fuzzystrmatch")]
fn datum_i32(datum: &OwnedDatum) -> Result<i32> {
  match datum {
    OwnedDatum::Int4(v) => Ok(*v),
    OwnedDatum::Int8(v) => i32::try_from(*v)
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "integer out of range")),
    OwnedDatum::Int2(v) => Ok(i32::from(*v)),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected integer argument",
    )),
  }
}

#[cfg(feature = "fuzzystrmatch")]
fn levenshtein_weighted(a: &str, b: &str, ins_cost: i32, del_cost: i32, sub_cost: i32) -> i32 {
  let ac: Vec<char> = a.chars().collect();
  let bc: Vec<char> = b.chars().collect();
  let n = bc.len();
  let mut prev: Vec<i32> = (0..=n).map(|j| j as i32 * ins_cost).collect();
  let mut curr = vec![0_i32; n + 1];
  for (i, &ca) in ac.iter().enumerate() {
    curr[0] = (i as i32 + 1) * del_cost;
    for (j, &cb) in bc.iter().enumerate() {
      let rep = prev[j] + if ca == cb { 0 } else { sub_cost };
      let del = prev[j + 1] + del_cost;
      let ins = curr[j] + ins_cost;
      curr[j + 1] = rep.min(del).min(ins);
    }
    swap(&mut prev, &mut curr);
  }
  prev[n]
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_levenshtein(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Int4(levenshtein_weighted(a, b, 1, 1, 1)))
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_levenshtein_cost(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  let ins = datum_i32(&args[2])?.max(0);
  let del = datum_i32(&args[3])?.max(0);
  let sub = datum_i32(&args[4])?.max(0);
  Ok(OwnedDatum::Int4(levenshtein_weighted(a, b, ins, del, sub)))
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_levenshtein_less_equal(
  args: &[OwnedDatum],
  _ctx: &mut dyn PluginCallCtx,
) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  let max_d = datum_i32(&args[2])?.max(0);
  let d = levenshtein_weighted(a, b, 1, 1, 1);
  Ok(OwnedDatum::Int4(d.min(max_d + 1)))
}

#[cfg(feature = "fuzzystrmatch")]
fn soundex_code(ch: char) -> Option<char> {
  match ch.to_ascii_uppercase() {
    'B' | 'F' | 'P' | 'V' => Some('1'),
    'C' | 'G' | 'J' | 'K' | 'Q' | 'S' | 'X' | 'Z' => Some('2'),
    'D' | 'T' => Some('3'),
    'L' => Some('4'),
    'M' | 'N' => Some('5'),
    'R' => Some('6'),
    _ => None,
  }
}

#[cfg(feature = "fuzzystrmatch")]
fn compute_soundex(input: &str) -> String {
  let letters: Vec<char> = input.chars().filter(|c| c.is_ascii_alphabetic()).collect();
  let Some(&first) = letters.first() else {
    return String::new();
  };
  let mut out = String::with_capacity(4);
  out.push(first.to_ascii_uppercase());
  let mut prev = soundex_code(first);
  for &ch in &letters[1..] {
    let code = soundex_code(ch);
    if let Some(d) = code
      && Some(d) != prev
    {
      out.push(d);
      if out.len() == 4 {
        break;
      }
    }
    if !matches!(ch.to_ascii_uppercase(), 'H' | 'W') {
      prev = code;
    }
  }
  while out.len() < 4 {
    out.push('0');
  }
  out
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_soundex(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Text(
    compute_soundex(datum_str(&args[0])?).into(),
  ))
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_difference(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let sa = compute_soundex(datum_str(&args[0])?);
  let sb = compute_soundex(datum_str(&args[1])?);
  let common = sa.bytes().zip(sb.bytes()).filter(|(a, b)| a == b).count() as i32;
  Ok(OwnedDatum::Int4(common))
}

#[cfg(feature = "fuzzystrmatch")]
fn is_vowel(ch: u8) -> bool {
  matches!(ch, b'A' | b'E' | b'I' | b'O' | b'U')
}

#[cfg(feature = "fuzzystrmatch")]
fn compute_metaphone(input: &str, max_len: usize) -> String {
  let word: Vec<u8> = input
    .bytes()
    .filter(u8::is_ascii_alphabetic)
    .map(|b| b.to_ascii_uppercase())
    .collect();
  if word.is_empty() || max_len == 0 {
    return String::new();
  }
  let mut out = String::with_capacity(max_len);
  let mut i = 0;
  if word.len() >= 2
    && matches!(
      (word[0], word[1]),
      (b'K', b'N') | (b'G', b'N') | (b'P', b'N') | (b'A', b'E') | (b'W', b'R')
    )
  {
    i = 1;
  } else if word[0] == b'X' {
    out.push('S');
    i = 1;
  }
  while i < word.len() && out.len() < max_len {
    let ch = word[i];
    if ch != b'C' && i > 0 && word[i - 1] == ch {
      i += 1;
      continue;
    }
    let next = word.get(i + 1).copied();
    let prev = (i > 0).then(|| word[i - 1]);
    match ch {
      b'A' | b'E' | b'I' | b'O' | b'U' => {
        if i == 0 {
          out.push(ch as char);
        }
      }
      b'B' => {
        if !(prev == Some(b'M') && i + 1 == word.len()) {
          out.push('B');
        }
      }
      b'C' => {
        if matches!(next, Some(b'H')) {
          out.push('X');
          i += 1;
        } else if matches!(next, Some(b'I' | b'E' | b'Y')) {
          out.push('S');
        } else {
          out.push('K');
        }
      }
      b'D' => {
        if matches!(next, Some(b'G')) && matches!(word.get(i + 2), Some(b'E' | b'I' | b'Y')) {
          out.push('J');
          i += 1;
        } else {
          out.push('T');
        }
      }
      b'F' | b'J' | b'L' | b'M' | b'N' | b'R' => out.push(ch as char),
      b'G' => {
        if matches!(next, Some(b'H')) && i + 2 < word.len() && !is_vowel(word[i + 2]) {
          i += 1;
        } else if matches!(next, Some(b'I' | b'E' | b'Y')) {
          out.push('J');
        } else {
          out.push('K');
        }
      }
      b'H' => {
        if prev.is_some_and(is_vowel) && next.is_some_and(is_vowel) {
          out.push('H');
        }
      }
      b'K' => {
        if prev != Some(b'C') {
          out.push('K');
        }
      }
      b'P' => {
        if next == Some(b'H') {
          out.push('F');
          i += 1;
        } else {
          out.push('P');
        }
      }
      b'Q' => out.push('K'),
      b'S' => {
        if next == Some(b'H') {
          out.push('X');
          i += 1;
        } else {
          out.push('S');
        }
      }
      b'T' => {
        if next == Some(b'H') {
          out.push('0');
          i += 1;
        } else {
          out.push('T');
        }
      }
      b'V' => out.push('F'),
      b'W' | b'Y' => {
        if next.is_some_and(is_vowel) {
          out.push(ch as char);
        }
      }
      b'X' => out.push_str("KS"),
      b'Z' => out.push('S'),
      _ => {}
    }
    i += 1;
  }
  out.truncate(max_len);
  out
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_metaphone(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let s = datum_str(&args[0])?;
  let max_len = datum_i32(&args[1])?.clamp(0, 64) as usize;
  Ok(OwnedDatum::Text(compute_metaphone(s, max_len).into()))
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_dmetaphone(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Text(
    compute_metaphone(datum_str(&args[0])?, 4).into(),
  ))
}

#[cfg(feature = "fuzzystrmatch")]
fn fn_dmetaphone_alt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Text(
    compute_metaphone(datum_str(&args[0])?, 4).into(),
  ))
}

#[cfg(all(
  test,
  any(feature = "citext", feature = "unaccent", feature = "fuzzystrmatch")
))]
mod tests {
  use std::rc::Rc;

  use anydb_plugin_spi::{LocalPluginCallCtx, PluginRegistry};

  use super::*;

  #[test]
  fn citext_unaccent_and_fuzzy_work() {
    let mut reg = PluginRegistry::new();
    #[cfg(feature = "citext")]
    reg.register_builtin(Rc::new(CitextPlugin));
    #[cfg(feature = "unaccent")]
    reg.register_builtin(Rc::new(UnaccentPlugin));
    #[cfg(feature = "fuzzystrmatch")]
    reg.register_builtin(Rc::new(FuzzyStrMatchPlugin));

    #[cfg(feature = "citext")]
    reg
      .install_builtin("citext", None, None, false, false)
      .unwrap();
    #[cfg(feature = "unaccent")]
    reg
      .install_builtin("unaccent", None, None, false, false)
      .unwrap();
    #[cfg(feature = "fuzzystrmatch")]
    reg
      .install_builtin("fuzzystrmatch", None, None, false, false)
      .unwrap();

    let mut ctx = LocalPluginCallCtx::default();
    #[cfg(feature = "citext")]
    assert_eq!(
      reg
        .resolve_func("citext_eq", 2)
        .unwrap()
        .eval_scalar(
          &[
            OwnedDatum::Text("Admin".into()),
            OwnedDatum::Text("admin".into())
          ],
          &mut ctx
        )
        .unwrap(),
      OwnedDatum::Bool(true)
    );

    #[cfg(feature = "unaccent")]
    assert_eq!(
      reg
        .resolve_func("unaccent", 1)
        .unwrap()
        .eval_scalar(&[OwnedDatum::Text("Éléphant".into())], &mut ctx)
        .unwrap(),
      OwnedDatum::Text("Elephant".into())
    );

    #[cfg(feature = "fuzzystrmatch")]
    {
      assert_eq!(
        reg
          .resolve_func("levenshtein", 2)
          .unwrap()
          .eval_scalar(
            &[
              OwnedDatum::Text("kitten".into()),
              OwnedDatum::Text("sitting".into())
            ],
            &mut ctx
          )
          .unwrap(),
        OwnedDatum::Int4(3)
      );
      assert_eq!(
        reg
          .resolve_func("soundex", 1)
          .unwrap()
          .eval_scalar(&[OwnedDatum::Text("Robert".into())], &mut ctx)
          .unwrap(),
        OwnedDatum::Text("R163".into())
      );
    }
  }
}
