//! Built-in PostgreSQL `pg_trgm` trigram similarity extension for `anydb`.
//!
//! Trigram extraction and the global/word similarity kernels mirror PostgreSQL
//! `contrib/pg_trgm/trgm_op.c`: each word is lower-cased and padded with two
//! leading and one trailing space, trigrams are compact `[char; 3]` values, and
//! word similarity runs the same incremental sliding window over positional
//! document trigrams. The compact representation avoids heap allocation per
//! trigram and keeps the window scan linear instead of cubic.

use core::{cell::Cell, cmp::Ordering, ptr::fn_addr_eq};
use std::borrow::Cow;

use anydb_plugin_core::{
  arity_err, array::SqlArrayBuilder, ascii_lower, datum_str, plugin_err,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch,
  PluginVolatility, ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use ihash::{HashMap, HashMapExt};
use zmij::Buffer as ZmijBuffer;

const GUC_SIM_THRESH: &str = "pg_trgm.similarity_threshold";
const GUC_WORD_THRESH: &str = "pg_trgm.word_similarity_threshold";
const GUC_STRICT_THRESH: &str = "pg_trgm.strict_word_similarity_threshold";

const DEFAULT_SIM_THRESH: f32 = 0.3;
const DEFAULT_WORD_THRESH: f32 = 0.6;
const DEFAULT_STRICT_THRESH: f32 = 0.5;

/// Trigrams are marked when they start a word.
const TRGM_BOUND_LEFT: u8 = 0x01;
/// Trigrams are marked when they end a word.
const TRGM_BOUND_RIGHT: u8 = 0x02;

/// A compact, zero-allocation trigram of three lower-cased characters.
type Trgm = [char; 3];

thread_local! {
  static TRGM_PARSE_CNT: Cell<u64> = const { Cell::new(0) };
  static TRGM_DYN_GUC_CNT: Cell<u64> = const { Cell::new(0) };
}

/// PostgreSQL `pg_trgm` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgTrgmPlugin;

impl PgTrgmPlugin {
  /// Threshold slot for `pg_trgm.similarity_threshold`.
  pub const THRESH_SIM: usize = 0;
  /// Threshold slot for `pg_trgm.word_similarity_threshold`.
  pub const THRESH_WORD: usize = 1;
  /// Threshold slot for `pg_trgm.strict_word_similarity_threshold`.
  pub const THRESH_STRICT: usize = 2;

  /// GUC key and default threshold for a `THRESH_*` slot.
  #[must_use]
  pub const fn thresh_guc(slot: usize) -> (&'static str, f32) {
    match slot {
      Self::THRESH_WORD => (GUC_WORD_THRESH, DEFAULT_WORD_THRESH),
      Self::THRESH_STRICT => (GUC_STRICT_THRESH, DEFAULT_STRICT_THRESH),
      _ => (GUC_SIM_THRESH, DEFAULT_SIM_THRESH),
    }
  }

  /// Validates and parses a `pg_trgm` threshold GUC value.
  pub fn parse_threshold(key: &str, raw: Option<&str>, default: f32) -> PluginResult<f32> {
    TRGM_PARSE_CNT.with(|c| c.set(c.get() + 1));
    let Some(raw) = raw else {
      return Ok(default);
    };
    let raw = raw.trim();
    if raw.is_empty() {
      return Ok(default);
    }
    let value = raw.parse::<f32>().map_err(|_| {
      plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid threshold for {key}: {raw}"),
      )
    })?;
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("threshold for {key} must be between 0 and 1: {raw}"),
      ));
    }
    Ok(value)
  }

  /// Matches a static `pg_trgm` threshold scalar pointer to `(op_kind, threshold_slot)`.
  #[must_use]
  pub fn match_thresh_scalar(ptr: ScalarPluginFnPtr) -> Option<(u8, usize)> {
    if fn_addr_eq(ptr, fn_similarity_op as ScalarPluginFnPtr) {
      Some((0, Self::THRESH_SIM))
    } else if fn_addr_eq(ptr, fn_word_similarity_op as ScalarPluginFnPtr) {
      Some((1, Self::THRESH_WORD))
    } else if fn_addr_eq(ptr, fn_word_similarity_commutator_op as ScalarPluginFnPtr) {
      Some((2, Self::THRESH_WORD))
    } else if fn_addr_eq(ptr, fn_strict_word_similarity_op as ScalarPluginFnPtr) {
      Some((3, Self::THRESH_STRICT))
    } else if fn_addr_eq(ptr, fn_strict_word_similarity_commutator_op as ScalarPluginFnPtr) {
      Some((4, Self::THRESH_STRICT))
    } else if fn_addr_eq(ptr, fn_show_limit as ScalarPluginFnPtr) {
      Some((5, Self::THRESH_SIM))
    } else {
      None
    }
  }

  /// Evaluates a matched `pg_trgm` threshold operation using a pre-resolved threshold.
  pub fn eval_thresh_op(op_kind: u8, arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
    match op_kind {
      0 => eval_sim_thresh(arg_li, threshold),
      1 => eval_word_thresh(arg_li, threshold),
      2 => eval_word_comm_thresh(arg_li, threshold),
      3 => eval_strict_thresh(arg_li, threshold),
      4 => eval_strict_comm_thresh(arg_li, threshold),
      5 => eval_show_limit_thresh(arg_li, threshold),
      _ => Err(PluginErr::NotFound("pg_trgm_thresh_op".into())),
    }
  }

  #[doc(hidden)]
  #[must_use]
  pub fn probe_cnt_for_test() -> (u64, u64) {
    (TRGM_PARSE_CNT.with(Cell::get), TRGM_DYN_GUC_CNT.with(Cell::get))
  }

  #[doc(hidden)]
  pub fn reset_probe_cnt_for_test() {
    TRGM_PARSE_CNT.with(|c| c.set(0));
    TRGM_DYN_GUC_CNT.with(|c| c.set(0));
  }
}

const TRGM_MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("pg_trgm"),
  default_version: Cow::Borrowed("1.6"),
  comment: Cow::Borrowed("text similarity measurement and index searching based on trigrams"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("pg_trgm"),
};

const fn bin_text_fn(
  name: &'static str,
  ret_ty: SqlType,
  volatility: PluginVolatility,
) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Text, SqlType::Text], ret_ty)
    .with_volatility(volatility)
}

const TRGM_FUNC_LI: &[SpiPluginFuncDef] = &[
  bin_text_fn("similarity", SqlType::Float4, PluginVolatility::Immutable),
  bin_text_fn("word_similarity", SqlType::Float4, PluginVolatility::Immutable),
  bin_text_fn("strict_word_similarity", SqlType::Float4, PluginVolatility::Immutable),
  bin_text_fn("similarity_dist", SqlType::Float4, PluginVolatility::Immutable),
  bin_text_fn("word_similarity_dist_op", SqlType::Float4, PluginVolatility::Immutable),
  bin_text_fn(
    "word_similarity_dist_commutator_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  bin_text_fn(
    "strict_word_similarity_dist_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  bin_text_fn(
    "strict_word_similarity_dist_commutator_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  bin_text_fn("similarity_op", SqlType::Bool, PluginVolatility::Stable),
  bin_text_fn("word_similarity_op", SqlType::Bool, PluginVolatility::Stable),
  bin_text_fn("word_similarity_commutator_op", SqlType::Bool, PluginVolatility::Stable),
  bin_text_fn("strict_word_similarity_op", SqlType::Bool, PluginVolatility::Stable),
  bin_text_fn(
    "strict_word_similarity_commutator_op",
    SqlType::Bool,
    PluginVolatility::Stable,
  ),
  SpiPluginFuncDef::static_scalar("show_trgm", &[SqlType::Text], SqlType::TextArray),
  SpiPluginFuncDef::static_scalar("show_limit", &[], SqlType::Float4)
    .with_volatility(PluginVolatility::Stable),
  SpiPluginFuncDef::static_scalar("set_limit", &[SqlType::Float4], SqlType::Float4)
    .with_volatility(PluginVolatility::Volatile),
];

const TRGM_OP_LI: &[PluginOpDef] = &[
  bin_op("%", SqlType::Bool, "similarity_op"),
  bin_op("<%", SqlType::Bool, "word_similarity_op"),
  bin_op("%>", SqlType::Bool, "word_similarity_commutator_op"),
  bin_op("<<%", SqlType::Bool, "strict_word_similarity_op"),
  bin_op("%>>", SqlType::Bool, "strict_word_similarity_commutator_op"),
  bin_op("<->", SqlType::Float4, "similarity_dist"),
  bin_op("<<->", SqlType::Float4, "word_similarity_dist_op"),
  bin_op("<->>", SqlType::Float4, "word_similarity_dist_commutator_op"),
  bin_op("<<<->", SqlType::Float4, "strict_word_similarity_dist_op"),
  bin_op(
    "<->>>",
    SqlType::Float4,
    "strict_word_similarity_dist_commutator_op",
  ),
];

const TRGM_GUC_LI: &[PluginGucDef] = &[
  PluginGucDef::static_def(
    GUC_SIM_THRESH,
    "0.3",
    "Sets the threshold used by the % operator.",
  ),
  PluginGucDef::static_def(
    GUC_WORD_THRESH,
    "0.6",
    "Sets the threshold used by the <% operator.",
  ),
  PluginGucDef::static_def(
    GUC_STRICT_THRESH,
    "0.5",
    "Sets the threshold used by the <<% operator.",
  ),
];

const TRGM_GIN: &[Cow<'static, str>] = &[Cow::Borrowed("gin_trgm_ops")];
const TRGM_GIST: &[Cow<'static, str>] = &[Cow::Borrowed("gist_trgm_ops")];
const TRGM_INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("gin", TRGM_GIN),
  PluginIndexAmDef::static_def("gist", TRGM_GIST),
];

const TRGM_PTR_LI: [ScalarPluginFnPtr; TRGM_FUNC_LI.len()] = [
  fn_similarity,
  fn_word_similarity,
  fn_strict_word_similarity,
  fn_similarity_dist,
  fn_word_similarity_dist,
  fn_word_similarity_dist_commutator,
  fn_strict_word_similarity_dist,
  fn_strict_word_similarity_dist_commutator,
  fn_similarity_op,
  fn_word_similarity_op,
  fn_word_similarity_commutator_op,
  fn_strict_word_similarity_op,
  fn_strict_word_similarity_commutator_op,
  fn_show_trgm,
  fn_show_limit,
  fn_set_limit,
];

impl PgPlugin for PgTrgmPlugin {
  fn manifest(&self) -> &PluginManifest {
    &TRGM_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    TRGM_FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    TRGM_OP_LI
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    TRGM_GUC_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    TRGM_INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    TRGM_PTR_LI
      .get(func_idx)
      .copied()
      .map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    match ascii_lower(name).as_ref() {
      "similarity" => fn_similarity(arg_li, host),
      "word_similarity" => fn_word_similarity(arg_li, host),
      "strict_word_similarity" => fn_strict_word_similarity(arg_li, host),
      "similarity_dist" => fn_similarity_dist(arg_li, host),
      "word_similarity_dist_op" => fn_word_similarity_dist(arg_li, host),
      "word_similarity_dist_commutator_op" => fn_word_similarity_dist_commutator(arg_li, host),
      "strict_word_similarity_dist_op" => fn_strict_word_similarity_dist(arg_li, host),
      "strict_word_similarity_dist_commutator_op" => {
        fn_strict_word_similarity_dist_commutator(arg_li, host)
      }
      "similarity_op" => fn_similarity_op(arg_li, host),
      "word_similarity_op" => fn_word_similarity_op(arg_li, host),
      "word_similarity_commutator_op" => fn_word_similarity_commutator_op(arg_li, host),
      "strict_word_similarity_op" => fn_strict_word_similarity_op(arg_li, host),
      "strict_word_similarity_commutator_op" => {
        fn_strict_word_similarity_commutator_op(arg_li, host)
      }
      "show_trgm" => fn_show_trgm(arg_li, host),
      "show_limit" => fn_show_limit(arg_li, host),
      "set_limit" => fn_set_limit(arg_li, host),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }

  fn invoke_set(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    Err(PluginErr::NotFound(name.into()))
  }
}

const fn bin_op(symbol: &'static str, ret_ty: SqlType, func_name: &'static str) -> PluginOpDef {
  PluginOpDef::static_binary(
    symbol,
    Some(SqlType::Text),
    SqlType::Text,
    ret_ty,
    func_name,
  )
}

/// Emits every word-positional trigram of `text` into `out`.
///
/// Words are maximal runs of alphanumeric characters; each word is lower-cased
/// and padded with two leading and one trailing space, exactly as PostgreSQL
/// does before extracting trigrams. When `bound_li` is supplied its
/// entries are OR-ed with [`TRGM_BOUND_LEFT`] / [`TRGM_BOUND_RIGHT`] for the
/// word's first and last trigrams.
fn push_trgm_li(text: &str, out: &mut Vec<Trgm>, bound_li: Option<&mut Vec<u8>>) {
  let mut bound_li = bound_li;
  for word in text.split(|c: char| !c.is_alphanumeric()) {
    if word.is_empty() {
      continue;
    }
    let start = out.len();
    let mut prev = ' ';
    let mut cur = ' ';
    for lc in word.chars().flat_map(char::to_lowercase) {
      out.push([prev, cur, lc]);
      prev = cur;
      cur = lc;
    }
    out.push([prev, cur, ' ']);
    if let Some(bound_li) = bound_li.as_deref_mut() {
      bound_li.resize(out.len(), 0);
      bound_li[start] |= TRGM_BOUND_LEFT;
      bound_li[out.len() - 1] |= TRGM_BOUND_RIGHT;
    }
  }
}

/// Sorted, de-duplicated trigrams of `text` (PostgreSQL `generate_trgm`).
fn unique_trgm_li(text: &str) -> Vec<Trgm> {
  let mut out = Vec::with_capacity(text.len() + 1);
  push_trgm_li(text, &mut out, None);
  out.sort_unstable();
  out.dedup();
  out
}

/// Counts common elements of two sorted trigram arrays without hashing.
fn intersection_cnt(left: &[Trgm], right: &[Trgm]) -> usize {
  let (mut i, mut j, mut cnt) = (0, 0, 0);
  while i < left.len() && j < right.len() {
    match left[i].cmp(&right[j]) {
      Ordering::Less => i += 1,
      Ordering::Greater => j += 1,
      Ordering::Equal => {
        cnt += 1;
        i += 1;
        j += 1;
      }
    }
  }
  cnt
}

/// Computes PostgreSQL trigram similarity `|A ∩ B| / |A ∪ B|`.
fn trigram_similarity(left: &str, right: &str) -> f32 {
  let left = unique_trgm_li(left);
  if left.is_empty() {
    return 0.0;
  }
  let right = unique_trgm_li(right);
  if right.is_empty() {
    return 0.0;
  }
  let count = intersection_cnt(&left, &right);
  let union = left.len() + right.len() - count;
  if union == 0 {
    0.0
  } else {
    count as f32 / union as f32
  }
}

/// PostgreSQL `CALCSML` with `DIVUNION`: `count / (len1 + len2 - count)`.
fn calc_sml(count: i32, len1: i32, len2: i32) -> f32 {
  let union = len1 + len2 - count;
  if union == 0 {
    0.0
  } else {
    count as f32 / union as f32
  }
}

/// Returns a fresh integer id for `trgm`, recording whether it belongs to the query.
fn trgm_id(map: &mut HashMap<Trgm, u32>, found_li: &mut Vec<bool>, trgm: Trgm) -> usize {
  if let Some(&id) = map.get(&trgm) {
    return id as usize;
  }
  let id = map.len() as u32;
  map.insert(trgm, id);
  found_li.push(false);
  id as usize
}

/// Computes `word_similarity(query, document)` with PostgreSQL semantics.
///
/// `strict == false` allows the window to start and end at any document
/// trigram; `strict == true` constrains it to whole-word bounds. When
/// `threshold` is set the scan short-circuits as soon as the threshold is met,
/// which is enough for the boolean operators.
fn trigram_word_similarity(
  query: &str,
  document: &str,
  strict: bool,
  threshold: Option<f32>,
) -> f32 {
  let query_trgm_li = unique_trgm_li(query);
  if query_trgm_li.is_empty() {
    return 0.0;
  }

  let mut doc_trgm_li = Vec::with_capacity(document.len() + 1);
  let mut bound_li = Vec::new();
  if strict {
    push_trgm_li(document, &mut doc_trgm_li, Some(&mut bound_li));
  } else {
    push_trgm_li(document, &mut doc_trgm_li, None);
  }
  if doc_trgm_li.is_empty() {
    return 0.0;
  }

  // Map every distinct trigram to a dense id; `found_li[id]` marks a query trigram.
  let mut id_map: HashMap<Trgm, u32> =
    HashMap::with_capacity(query_trgm_li.len() + doc_trgm_li.len());
  let mut found_li: Vec<bool> = Vec::with_capacity(query_trgm_li.len() + doc_trgm_li.len());
  for &trgm in &query_trgm_li {
    let id = trgm_id(&mut id_map, &mut found_li, trgm);
    found_li[id] = true;
  }
  let doc_id_li: Vec<u32> = doc_trgm_li
    .iter()
    .map(|&trgm| trgm_id(&mut id_map, &mut found_li, trgm) as u32)
    .collect();

  let query_cnt = query_trgm_li.len() as i32;
  let doc_len = doc_id_li.len() as i32;
  let mut last_pos_li = vec![-1_i32; found_li.len()];
  let mut window_cnt = 0_i32;
  let mut hit_cnt = 0_i32;
  let mut lower = if strict { 0 } else { -1 };
  let mut best = 0.0_f32;

  for pos in 0..doc_len {
    let id = doc_id_li[pos as usize] as usize;
    if lower >= 0 || found_li[id] {
      if last_pos_li[id] < 0 {
        window_cnt += 1;
        if found_li[id] {
          hit_cnt += 1;
        }
      }
      last_pos_li[id] = pos;
    }

    let trigger = if strict {
      bound_li[pos as usize] & TRGM_BOUND_RIGHT != 0
    } else {
      found_li[id]
    };
    if !trigger {
      continue;
    }

    let upper = pos;
    if lower == -1 {
      lower = pos;
      window_cnt = 1;
    }
    let mut cur = calc_sml(hit_cnt, query_cnt, window_cnt);
    let mut tmp_hit = hit_cnt;
    let mut tmp_window = window_cnt;
    let prev_lower = lower;
    let mut tmp_lower = lower;
    while tmp_lower <= upper {
      if !strict || bound_li[tmp_lower as usize] & TRGM_BOUND_LEFT != 0 {
        let score = calc_sml(tmp_hit, query_cnt, tmp_window);
        if score > cur {
          cur = score;
          window_cnt = tmp_window;
          lower = tmp_lower;
          hit_cnt = tmp_hit;
        }
        if let Some(threshold) = threshold
          && cur >= threshold
        {
          return cur;
        }
      }
      let tmp_id = doc_id_li[tmp_lower as usize] as usize;
      if last_pos_li[tmp_id] == tmp_lower {
        tmp_window -= 1;
        if found_li[tmp_id] {
          tmp_hit -= 1;
        }
      }
      tmp_lower += 1;
    }
    if cur > best {
      best = cur;
    }
    if let Some(threshold) = threshold
      && best >= threshold
    {
      return best;
    }
    let mut drop_pos = prev_lower;
    while drop_pos < lower {
      let drop_id = doc_id_li[drop_pos as usize] as usize;
      if last_pos_li[drop_id] == drop_pos {
        last_pos_li[drop_id] = -1;
      }
      drop_pos += 1;
    }
  }
  best
}

fn text_pair<'a>(arg_li: &[Datum<'a>], name: &str) -> PluginResult<(&'a str, &'a str)> {
  let [left, right] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  Ok((datum_str(left)?, datum_str(right)?))
}

fn text_one<'a>(arg_li: &[Datum<'a>], name: &str) -> PluginResult<&'a str> {
  let [value] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  datum_str(value)
}

fn read_thresh(host: &dyn PluginHost, key: &str, default: f32) -> PluginResult<f32> {
  TRGM_DYN_GUC_CNT.with(|c| c.set(c.get() + 1));
  let raw = host.get_guc(key);
  PgTrgmPlugin::parse_threshold(key, raw.as_deref(), default)
}

fn eval_word_score(
  arg_li: &[Datum<'_>],
  name: &str,
  strict: bool,
  swap: bool,
  dist: bool,
) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, name)?;
  let (q, d) = if swap { (right, left) } else { (left, right) };
  let score = trigram_word_similarity(q, d, strict, None);
  Ok(OwnedDatum::Float4(if dist { 1.0 - score } else { score }))
}

fn fn_similarity(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, "similarity")?;
  Ok(OwnedDatum::Float4(trigram_similarity(left, right)))
}

fn fn_word_similarity(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_word_score(arg_li, "word_similarity", false, false, false)
}

fn fn_strict_word_similarity(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_word_score(arg_li, "strict_word_similarity", true, false, false)
}

fn fn_similarity_dist(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, "similarity_dist")?;
  Ok(OwnedDatum::Float4(1.0 - trigram_similarity(left, right)))
}

fn fn_word_similarity_dist(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_word_score(arg_li, "word_similarity_dist_op", false, false, true)
}

fn fn_word_similarity_dist_commutator(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  eval_word_score(arg_li, "word_similarity_dist_commutator_op", false, true, true)
}

fn fn_strict_word_similarity_dist(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  eval_word_score(arg_li, "strict_word_similarity_dist_op", true, false, true)
}

fn fn_strict_word_similarity_dist_commutator(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  eval_word_score(arg_li, "strict_word_similarity_dist_commutator_op", true, true, true)
}

fn eval_sim_thresh(arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, "similarity_op")?;
  Ok(OwnedDatum::Bool(trigram_similarity(left, right) >= threshold))
}

fn eval_word_pair_thresh(
  arg_li: &[Datum<'_>],
  name: &str,
  strict: bool,
  swap: bool,
  threshold: f32,
) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, name)?;
  let (q, d) = if swap { (right, left) } else { (left, right) };
  Ok(OwnedDatum::Bool(
    trigram_word_similarity(q, d, strict, Some(threshold)) >= threshold,
  ))
}

fn eval_word_thresh(arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
  eval_word_pair_thresh(arg_li, "word_similarity_op", false, false, threshold)
}

fn eval_word_comm_thresh(arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
  eval_word_pair_thresh(arg_li, "word_similarity_commutator_op", false, true, threshold)
}

fn eval_strict_thresh(arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
  eval_word_pair_thresh(arg_li, "strict_word_similarity_op", true, false, threshold)
}

fn eval_strict_comm_thresh(arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
  eval_word_pair_thresh(arg_li, "strict_word_similarity_commutator_op", true, true, threshold)
}

fn eval_show_limit_thresh(_arg_li: &[Datum<'_>], threshold: f32) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Float4(threshold))
}

fn fn_similarity_op(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_sim_thresh(arg_li, read_thresh(host, GUC_SIM_THRESH, DEFAULT_SIM_THRESH)?)
}

fn fn_word_similarity_op(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_word_thresh(arg_li, read_thresh(host, GUC_WORD_THRESH, DEFAULT_WORD_THRESH)?)
}

fn fn_word_similarity_commutator_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  eval_word_comm_thresh(arg_li, read_thresh(host, GUC_WORD_THRESH, DEFAULT_WORD_THRESH)?)
}

fn fn_strict_word_similarity_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  eval_strict_thresh(arg_li, read_thresh(host, GUC_STRICT_THRESH, DEFAULT_STRICT_THRESH)?)
}

fn fn_strict_word_similarity_commutator_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  eval_strict_comm_thresh(arg_li, read_thresh(host, GUC_STRICT_THRESH, DEFAULT_STRICT_THRESH)?)
}

fn fn_show_trgm(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let value = text_one(arg_li, "show_trgm")?;
  let trgm_li = unique_trgm_li(value);
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::Text, trgm_li.len(), false, trgm_li.len() * 3)
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "trigram array length"))?;
  let mut buf = [0_u8; 12];
  for trgm in &trgm_li {
    let mut len = 0;
    for ch in trgm {
      let encoded = ch.encode_utf8(&mut buf[len..]);
      len += encoded.len();
    }
    builder
      .push_varlen_bytes(&buf[..len])
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "trigram array element"))?;
  }
  let array = builder
    .finish()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "trigram array"))?;
  Ok(OwnedDatum::Array(array))
}

fn fn_show_limit(_arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  eval_show_limit_thresh(&[], read_thresh(host, GUC_SIM_THRESH, DEFAULT_SIM_THRESH)?)
}

fn fn_set_limit(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [value] = arg_li else {
    return Err(arity_err("set_limit", arg_li.len()));
  };
  let mut val = match value {
    Datum::Float4(value) => *value,
    Datum::Float8(value) => *value as f32,
    Datum::Int2(value) => f32::from(*value),
    Datum::Int4(value) => *value as f32,
    Datum::Int8(value) => *value as f32,
    Datum::Numeric(value) => decimal_to_f64_lossy(value.as_bytes()).ok_or_else(|| {
      plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "set_limit expects a real value in [0, 1]",
      )
    })? as f32,
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "set_limit expects a real value in [0, 1]",
      ));
    }
  };
  if val == 0.0 {
    val = 0.0;
  }
  if !(0.0..=1.0).contains(&val) {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "similarity threshold must be between 0 and 1",
    ));
  }
  let mut buffer = ZmijBuffer::new();
  host.set_guc(GUC_SIM_THRESH, buffer.format_finite(val));
  Ok(OwnedDatum::Float4(val))
}

fn decimal_to_f64_lossy(raw: &[u8]) -> Option<f64> {
  let tag = *raw.first()?;
  match tag {
    // NUMERIC_SMALL: i128 BE coef + i16 BE scale.
    3 if raw.len() >= 19 => {
      let coef = i128::from_be_bytes(raw[1..17].try_into().ok()?);
      let scale = i16::from_be_bytes([raw[17], raw[18]]);
      Some((coef as f64) * 10_f64.powi(-i32::from(scale)))
    }
    // NUMERIC_BIG: u8 sign + i64 BE scale + u32 BE len + BE mag bytes.
    4 if raw.len() >= 14 => {
      let sign = raw[1];
      let scale = i64::from_be_bytes(raw[2..10].try_into().ok()?);
      let mag_len = usize::try_from(u32::from_be_bytes(raw[10..14].try_into().ok()?)).ok()?;
      let mag = raw.get(14..14 + mag_len)?;
      let mut acc = 0.0_f64;
      for &byte in mag {
        acc = acc * 256.0 + f64::from(byte);
      }
      let scaled = if let Ok(exp) = i32::try_from(scale) {
        acc * 10_f64.powi(-exp)
      } else {
        return None;
      };
      Some(if sign == 1 { -scaled } else { scaled })
    }
    _ => None,
  }
}
