//! Built-in PostgreSQL `pg_trgm` trigram similarity extension for `anydb`.

use core::str::from_utf8;

use anydb_base::{OwnedDatum, PgArray, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType};
use anydb_plugin_spi::{
  PgPlugin, PluginCallCtx, PluginFuncDef, PluginGucDef, PluginIndexAmDef, PluginManifest,
  PluginOpDef, PluginVolatility, Result, plugin_err,
};
use ihash::{HashSet, HashSetExt};

const GUC_SIM_THRESH: &str = "pg_trgm.similarity_threshold";
const GUC_WORD_THRESH: &str = "pg_trgm.word_similarity_threshold";
const GUC_STRICT_THRESH: &str = "pg_trgm.strict_word_similarity_threshold";

/// PostgreSQL `pg_trgm` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgTrgmPlugin;

impl PgPlugin for PgTrgmPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("pg_trgm"),
      default_version: String::from("1.6"),
      comment: String::from("text similarity measurement and index searching based on trigrams"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("pg_trgm"),
    }
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn(
        "similarity",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Float4,
        fn_similarity,
      ),
      PluginFuncDef::scalar_fn(
        "word_similarity",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Float4,
        fn_word_similarity,
      ),
      PluginFuncDef::scalar_fn(
        "strict_word_similarity",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Float4,
        fn_strict_word_similarity,
      ),
      PluginFuncDef::scalar_fn(
        "similarity_dist",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Float4,
        fn_similarity_dist,
      ),
      PluginFuncDef::scalar_fn(
        "word_similarity_dist_op",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Float4,
        fn_word_similarity_dist,
      ),
      PluginFuncDef::scalar_fn(
        "strict_word_similarity_dist_op",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Float4,
        fn_strict_word_similarity_dist,
      ),
      PluginFuncDef::scalar_fn(
        "similarity_op",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_similarity_op,
      )
      .with_volatility(PluginVolatility::Stable),
      PluginFuncDef::scalar_fn(
        "word_similarity_op",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_word_similarity_op,
      )
      .with_volatility(PluginVolatility::Stable),
      PluginFuncDef::scalar_fn(
        "word_similarity_commutator_op",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_word_similarity_commutator_op,
      )
      .with_volatility(PluginVolatility::Stable),
      PluginFuncDef::scalar_fn(
        "show_trgm",
        vec![SqlType::Text],
        SqlType::AnyArray,
        fn_show_trgm,
      ),
      PluginFuncDef::scalar_fn("show_limit", vec![], SqlType::Float4, fn_show_limit)
        .with_volatility(PluginVolatility::Stable),
      PluginFuncDef::scalar_fn(
        "set_limit",
        vec![SqlType::Float4],
        SqlType::Float4,
        fn_set_limit,
      )
      .with_volatility(PluginVolatility::Volatile),
    ]
  }

  fn op_li(&self) -> Vec<PluginOpDef> {
    vec![
      bin_op("%", SqlType::Bool, "similarity_op"),
      bin_op("<%", SqlType::Bool, "word_similarity_op"),
      bin_op("%>", SqlType::Bool, "word_similarity_commutator_op"),
      bin_op("<->", SqlType::Float4, "similarity_dist"),
      bin_op("<->>", SqlType::Float4, "word_similarity_dist_op"),
      bin_op("<<->", SqlType::Float4, "strict_word_similarity_dist_op"),
    ]
  }

  fn guc_li(&self) -> Vec<PluginGucDef> {
    vec![
      PluginGucDef {
        name: String::from(GUC_SIM_THRESH),
        default_val: String::from("0.3"),
        short_desc: String::from("Sets the threshold used by the % operator."),
      },
      PluginGucDef {
        name: String::from(GUC_WORD_THRESH),
        default_val: String::from("0.6"),
        short_desc: String::from("Sets the threshold used by the <% operator."),
      },
      PluginGucDef {
        name: String::from(GUC_STRICT_THRESH),
        default_val: String::from("0.5"),
        short_desc: String::from("Sets the threshold used by the <<% operator."),
      },
    ]
  }

  fn index_am_li(&self) -> Vec<PluginIndexAmDef> {
    vec![
      PluginIndexAmDef {
        name: String::from("gin"),
        opclass_li: vec![String::from("gin_trgm_ops")],
      },
      PluginIndexAmDef {
        name: String::from("gist"),
        opclass_li: vec![String::from("gist_trgm_ops")],
      },
    ]
  }
}

fn bin_op(symbol: &str, ret_ty: SqlType, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: Some(SqlType::Text),
    right_ty: SqlType::Text,
    ret_ty,
    func_name: func_name.to_owned(),
  }
}

/// Extracts PostgreSQL-compatible lower-case word-padded trigrams (`  word `).
pub fn extract_trigrams(input: &str) -> Vec<String> {
  let mut set: HashSet<String> = HashSet::new();
  for word in input
    .split(|c: char| !c.is_alphanumeric())
    .filter(|w| !w.is_empty())
  {
    let mut padded = String::with_capacity(word.len() + 3);
    padded.push_str("  ");
    for ch in word.chars() {
      for lc in ch.to_lowercase() {
        padded.push(lc);
      }
    }
    padded.push(' ');
    let chars: Vec<char> = padded.chars().collect();
    for win in chars.windows(3) {
      let trigram: String = win.iter().collect();
      set.insert(trigram);
    }
  }
  let mut out: Vec<String> = set.into_iter().collect();
  out.sort();
  out
}

fn word_trigram_sets(input: &str) -> Vec<HashSet<String>> {
  input
    .split(|c: char| !c.is_alphanumeric())
    .filter(|w| !w.is_empty())
    .map(extract_trigrams)
    .map(|list| list.into_iter().collect())
    .collect()
}

/// Computes PostgreSQL trigram similarity (`|A ∩ B| / |A ∪ B|`) between two strings.
pub fn trigram_similarity(left: &str, right: &str) -> f32 {
  let a: HashSet<String> = extract_trigrams(left).into_iter().collect();
  let b: HashSet<String> = extract_trigrams(right).into_iter().collect();
  if a.is_empty() && b.is_empty() {
    return 0.0;
  }
  let inter = a.iter().filter(|t| b.contains(*t)).count();
  let union = a.len() + b.len() - inter;
  if union == 0 {
    0.0
  } else {
    inter as f32 / union as f32
  }
}

/// Computes `word_similarity(query, document)` using the best contiguous word window.
pub fn trigram_word_similarity(query: &str, document: &str, strict: bool) -> f32 {
  let query_set: HashSet<String> = extract_trigrams(query).into_iter().collect();
  if query_set.is_empty() {
    return 0.0;
  }
  let doc_words = word_trigram_sets(document);
  if doc_words.is_empty() {
    return 0.0;
  }
  let mut best = 0.0_f32;
  for start in 0..doc_words.len() {
    let mut win_set: HashSet<String> = HashSet::new();
    let max_end = if strict { start + 1 } else { doc_words.len() };
    for word_set in &doc_words[start..max_end] {
      for t in word_set {
        win_set.insert(t.clone());
      }
      let inter = query_set.iter().filter(|t| win_set.contains(*t)).count();
      let union = query_set.len() + win_set.len() - inter;
      if union > 0 {
        let score = inter as f32 / union as f32;
        if score > best {
          best = score;
        }
      }
    }
  }
  best
}

fn datum_str(datum: &OwnedDatum) -> Result<&str> {
  match datum {
    OwnedDatum::Text(s) => Ok(s.as_str()),
    OwnedDatum::Bytea(b) => from_utf8(b.as_slice())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid UTF-8 argument")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text argument",
    )),
  }
}

fn read_thresh(ctx: &dyn PluginCallCtx, key: &str, default: f32) -> f32 {
  ctx
    .get_guc(key)
    .and_then(|raw| raw.parse::<f32>().ok())
    .unwrap_or(default)
}

fn fn_similarity(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Float4(trigram_similarity(a, b)))
}

fn fn_word_similarity(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Float4(trigram_word_similarity(a, b, false)))
}

fn fn_strict_word_similarity(
  args: &[OwnedDatum],
  _ctx: &mut dyn PluginCallCtx,
) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Float4(trigram_word_similarity(a, b, true)))
}

fn fn_similarity_dist(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Float4(1.0 - trigram_similarity(a, b)))
}

fn fn_word_similarity_dist(
  args: &[OwnedDatum],
  _ctx: &mut dyn PluginCallCtx,
) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Float4(
    1.0 - trigram_word_similarity(a, b, false),
  ))
}

fn fn_strict_word_similarity_dist(
  args: &[OwnedDatum],
  _ctx: &mut dyn PluginCallCtx,
) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  Ok(OwnedDatum::Float4(
    1.0 - trigram_word_similarity(a, b, true),
  ))
}

fn fn_similarity_op(args: &[OwnedDatum], ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  let thresh = read_thresh(ctx, GUC_SIM_THRESH, 0.3);
  Ok(OwnedDatum::Bool(trigram_similarity(a, b) >= thresh))
}

fn fn_word_similarity_op(args: &[OwnedDatum], ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  let thresh = read_thresh(ctx, GUC_WORD_THRESH, 0.6);
  Ok(OwnedDatum::Bool(
    trigram_word_similarity(a, b, false) >= thresh,
  ))
}

fn fn_word_similarity_commutator_op(
  args: &[OwnedDatum],
  ctx: &mut dyn PluginCallCtx,
) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let b = datum_str(&args[1])?;
  let thresh = read_thresh(ctx, GUC_WORD_THRESH, 0.6);
  Ok(OwnedDatum::Bool(
    trigram_word_similarity(b, a, false) >= thresh,
  ))
}

fn fn_show_trgm(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let a = datum_str(&args[0])?;
  let list = extract_trigrams(a);
  let slice: Vec<&str> = list.iter().map(String::as_str).collect();
  Ok(OwnedDatum::Array(PgArray::from_text_slice(&slice)))
}

fn fn_show_limit(_args: &[OwnedDatum], ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Float4(read_thresh(ctx, GUC_SIM_THRESH, 0.3)))
}

fn fn_set_limit(args: &[OwnedDatum], ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let val = match args[0] {
    OwnedDatum::Float4(v) => v,
    OwnedDatum::Float8(v) => v as f32,
    OwnedDatum::Int4(v) => v as f32,
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "set_limit expects a real value in [0, 1]",
      ));
    }
  };
  if !(0.0..=1.0).contains(&val) {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "similarity threshold must be between 0 and 1",
    ));
  }
  let text = format!("{val}");
  ctx.set_guc(GUC_SIM_THRESH, &text)?;
  Ok(OwnedDatum::Float4(val))
}

#[cfg(test)]
mod tests {
  use std::rc::Rc;

  use anydb_plugin_spi::{LocalPluginCallCtx, PluginRegistry};

  use super::*;

  #[test]
  fn trgm_similarity_and_threshold() {
    let mut reg = PluginRegistry::new();
    reg.register_builtin(Rc::new(PgTrgmPlugin));
    reg
      .install_builtin("pg_trgm", None, None, false, false)
      .unwrap();

    let sim_fn = reg.resolve_func("similarity", 2).unwrap().clone();
    let trgm_fn = reg.resolve_func("show_trgm", 1).unwrap().clone();
    let set_limit_fn = reg.resolve_func("set_limit", 1).unwrap().clone();
    let op_name = reg
      .resolve_op("%", Some(SqlType::Text), SqlType::Text)
      .unwrap()
      .func_name
      .clone();
    let op_fn = reg.resolve_func(&op_name, 2).unwrap().clone();

    let mut ctx = LocalPluginCallCtx::new(Some(reg.guc_map_mut()));
    let sim = sim_fn
      .eval_scalar(
        &[
          OwnedDatum::Text("word".into()),
          OwnedDatum::Text("two words".into()),
        ],
        &mut ctx,
      )
      .unwrap();
    let OwnedDatum::Float4(val) = sim else {
      panic!("expected float4");
    };
    assert!(val > 0.3 && val < 0.5, "unexpected similarity {val}");

    let trgm = trgm_fn
      .eval_scalar(&[OwnedDatum::Text("abc".into())], &mut ctx)
      .unwrap();
    let OwnedDatum::Array(arr) = trgm else {
      panic!("expected array");
    };
    assert_eq!(arr.as_ref().len(), 4);

    set_limit_fn
      .eval_scalar(&[OwnedDatum::Float4(0.95)], &mut ctx)
      .unwrap();
    let matched = op_fn
      .eval_scalar(
        &[
          OwnedDatum::Text("word".into()),
          OwnedDatum::Text("two words".into()),
        ],
        &mut ctx,
      )
      .unwrap();
    assert_eq!(matched, OwnedDatum::Bool(false));
  }
}
