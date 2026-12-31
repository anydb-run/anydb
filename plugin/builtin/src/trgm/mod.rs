//! Built-in PostgreSQL `pg_trgm` trigram similarity extension.
//!
//! Threshold operators read their GUC through [`PluginHost::get_guc_f32`],
//! which hosts memoize per statement epoch, so every scalar including the
//! host-aware ones dispatches through static pointers.

mod scan;
mod similar;

use std::borrow::Cow;

use anydb_plugin_core::{SQLSTATE_INVALID_PARAMETER_VALUE, args, f32, plugin_err, text};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch, PluginSetBuf,
  PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use scan::{trgm_text_array, trigram_similarity, unique_trgm_li};
use similar::trigram_word_similarity;
use zmij::Buffer as ZmijBuffer;

const GUC_SIM: &str = "pg_trgm.similarity_threshold";
const GUC_WORD: &str = "pg_trgm.word_similarity_threshold";
const GUC_STRICT: &str = "pg_trgm.strict_word_similarity_threshold";

const DEFAULT_SIM: f32 = 0.3;
const DEFAULT_WORD: f32 = 0.6;
const DEFAULT_STRICT: f32 = 0.5;

/// Three-byte trigram in PostgreSQL's compact representation.
type Trgm = [u8; 3];
/// Trigram starting a word.
const TRGM_BOUND_LEFT: u8 = 0x01;
/// Trigram ending a word.
const TRGM_BOUND_RIGHT: u8 = 0x02;

/// PostgreSQL `pg_trgm` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgTrgmPlugin;

const MANIFEST: PluginManifest = PluginManifest {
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

const fn text_pair_def(
  name: &'static str,
  ret_ty: SqlType,
  volatility: PluginVolatility,
) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Text, SqlType::Text], ret_ty)
    .with_volatility(volatility)
}

const FUNC_LI: &[SpiPluginFuncDef] = &[
  text_pair_def("similarity", SqlType::Float4, PluginVolatility::Immutable),
  text_pair_def(
    "word_similarity",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def(
    "strict_word_similarity",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def(
    "similarity_dist",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def(
    "word_similarity_dist_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def(
    "word_similarity_dist_commutator_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def(
    "strict_word_similarity_dist_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def(
    "strict_word_similarity_dist_commutator_op",
    SqlType::Float4,
    PluginVolatility::Immutable,
  ),
  text_pair_def("similarity_op", SqlType::Bool, PluginVolatility::Stable),
  text_pair_def(
    "word_similarity_op",
    SqlType::Bool,
    PluginVolatility::Stable,
  ),
  text_pair_def(
    "word_similarity_commutator_op",
    SqlType::Bool,
    PluginVolatility::Stable,
  ),
  text_pair_def(
    "strict_word_similarity_op",
    SqlType::Bool,
    PluginVolatility::Stable,
  ),
  text_pair_def(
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

/// Dispatch table aligned by index with [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len()] = [
  PluginScalarDispatch::Ptr(fn_similarity),
  PluginScalarDispatch::Ptr(fn_word_similarity),
  PluginScalarDispatch::Ptr(fn_strict_word_similarity),
  PluginScalarDispatch::Ptr(fn_similarity_dist),
  PluginScalarDispatch::Ptr(fn_word_similarity_dist),
  PluginScalarDispatch::Ptr(fn_word_similarity_dist_commutator),
  PluginScalarDispatch::Ptr(fn_strict_word_similarity_dist),
  PluginScalarDispatch::Ptr(fn_strict_word_similarity_dist_commutator),
  PluginScalarDispatch::Host(fn_similarity_op),
  PluginScalarDispatch::Host(fn_word_similarity_op),
  PluginScalarDispatch::Host(fn_word_similarity_commutator_op),
  PluginScalarDispatch::Host(fn_strict_word_similarity_op),
  PluginScalarDispatch::Host(fn_strict_word_similarity_commutator_op),
  PluginScalarDispatch::Ptr(fn_show_trgm),
  PluginScalarDispatch::Host(fn_show_limit),
  PluginScalarDispatch::Host(fn_set_limit),
];

const OP_LI: &[PluginOpDef] = &[
  bin_op("%", SqlType::Bool, "similarity_op"),
  bin_op("<%", SqlType::Bool, "word_similarity_op"),
  bin_op("%>", SqlType::Bool, "word_similarity_commutator_op"),
  bin_op("<<%", SqlType::Bool, "strict_word_similarity_op"),
  bin_op("%>>", SqlType::Bool, "strict_word_similarity_commutator_op"),
  bin_op("<->", SqlType::Float4, "similarity_dist"),
  bin_op("<<->", SqlType::Float4, "word_similarity_dist_op"),
  bin_op(
    "<->>",
    SqlType::Float4,
    "word_similarity_dist_commutator_op",
  ),
  bin_op("<<<->", SqlType::Float4, "strict_word_similarity_dist_op"),
  bin_op(
    "<->>>",
    SqlType::Float4,
    "strict_word_similarity_dist_commutator_op",
  ),
];

const GUC_LI: &[PluginGucDef] = &[
  PluginGucDef::static_def(GUC_SIM, "0.3", "Sets the threshold used by the % operator.")
    .with_check(check_sim),
  PluginGucDef::static_def(
    GUC_WORD,
    "0.6",
    "Sets the threshold used by the <% operator.",
  )
  .with_check(check_word),
  PluginGucDef::static_def(
    GUC_STRICT,
    "0.5",
    "Sets the threshold used by the <<% operator.",
  )
  .with_check(check_strict),
];

const OPCLASS_GIN: &[Cow<'static, str>] = &[Cow::Borrowed("gin_trgm_ops")];
const OPCLASS_GIST: &[Cow<'static, str>] = &[Cow::Borrowed("gist_trgm_ops")];
const INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("gin", OPCLASS_GIN),
  PluginIndexAmDef::static_def("gist", OPCLASS_GIST),
];

impl PgPlugin for PgTrgmPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    OP_LI
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    GUC_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    DISPATCH_LI.get(func_idx).copied()
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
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

fn invalid_parameter(name: &str, detail: &str) -> PluginErr {
  plugin_err(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    format!("invalid value for parameter \"{name}\": {detail}"),
  )
}

/// GUC check hook: the value must be a real in `0..=1`.
fn check_unit_interval(raw: &str, name: &str) -> PluginResult<()> {
  let raw = raw.trim();
  let value: f32 = raw
    .parse()
    .map_err(|_| invalid_parameter(name, &format!("\"{raw}\"")))?;
  ensure_unit_interval(value, name)
}

fn ensure_unit_interval(value: f32, name: &str) -> PluginResult<()> {
  (0.0..=1.0).contains(&value).then_some(()).ok_or_else(|| {
    invalid_parameter(
      name,
      &format!("{value} is outside the valid range (0 .. 1)"),
    )
  })
}

fn check_sim(raw: &str) -> PluginResult<()> {
  check_unit_interval(raw, GUC_SIM)
}

fn check_word(raw: &str) -> PluginResult<()> {
  check_unit_interval(raw, GUC_WORD)
}

fn check_strict(raw: &str) -> PluginResult<()> {
  check_unit_interval(raw, GUC_STRICT)
}

/// Binds a pair of `text` arguments in `(query, document)` operator order.
fn text_pair<'a>(arg_li: &'a [Datum<'a>], swap: bool) -> PluginResult<(&'a str, &'a str)> {
  let [left, right] = args::<2>(arg_li)?;
  let (left, right) = (text(left)?, text(right)?);
  Ok(if swap { (right, left) } else { (left, right) })
}

/// Shared body of the `(text, text) -> float4` word distance family.
fn word_score(
  arg_li: &[Datum<'_>],
  strict: bool,
  swap: bool,
  distance: bool,
) -> PluginResult<OwnedDatum> {
  let (query, document) = text_pair(arg_li, swap)?;
  let score = trigram_word_similarity(query, document, strict, None);
  Ok(OwnedDatum::Float4(if distance {
    1.0 - score
  } else {
    score
  }))
}

/// Shared body of the threshold boolean operators.
fn word_threshold(
  arg_li: &[Datum<'_>],
  host: &dyn PluginHost,
  guc: &str,
  default: f32,
  strict: bool,
  swap: bool,
) -> PluginResult<OwnedDatum> {
  let threshold = guc_threshold(host, guc, default);
  let (query, document) = text_pair(arg_li, swap)?;
  Ok(OwnedDatum::Bool(
    trigram_word_similarity(query, document, strict, Some(threshold)) >= threshold,
  ))
}

/// Reads a threshold GUC, falling back to its registered default when the
/// host has no value for the name.
fn guc_threshold(host: &dyn PluginHost, guc: &str, default: f32) -> f32 {
  match host.get_guc_f32(guc) {
    Some(value) => value,
    None => default,
  }
}

fn fn_similarity(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, false)?;
  Ok(OwnedDatum::Float4(trigram_similarity(left, right)))
}

fn fn_word_similarity(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  word_score(arg_li, false, false, false)
}

fn fn_strict_word_similarity(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  word_score(arg_li, true, false, false)
}

fn fn_similarity_dist(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, false)?;
  Ok(OwnedDatum::Float4(1.0 - trigram_similarity(left, right)))
}

fn fn_word_similarity_dist(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  word_score(arg_li, false, false, true)
}

fn fn_word_similarity_dist_commutator(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  word_score(arg_li, false, true, true)
}

fn fn_strict_word_similarity_dist(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  word_score(arg_li, true, false, true)
}

fn fn_strict_word_similarity_dist_commutator(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  word_score(arg_li, true, true, true)
}

fn fn_similarity_op(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let (left, right) = text_pair(arg_li, false)?;
  Ok(OwnedDatum::Bool(
    trigram_similarity(left, right) >= guc_threshold(host, GUC_SIM, DEFAULT_SIM),
  ))
}

fn fn_word_similarity_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  word_threshold(arg_li, host, GUC_WORD, DEFAULT_WORD, false, false)
}

fn fn_word_similarity_commutator_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  word_threshold(arg_li, host, GUC_WORD, DEFAULT_WORD, false, true)
}

fn fn_strict_word_similarity_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  word_threshold(arg_li, host, GUC_STRICT, DEFAULT_STRICT, true, false)
}

fn fn_strict_word_similarity_commutator_op(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  word_threshold(arg_li, host, GUC_STRICT, DEFAULT_STRICT, true, true)
}

fn fn_show_trgm(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Array(trgm_text_array(&unique_trgm_li(text(
    value,
  )?))?))
}

fn fn_show_limit(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  args::<0>(arg_li)?;
  Ok(OwnedDatum::Float4(guc_threshold(
    host,
    GUC_SIM,
    DEFAULT_SIM,
  )))
}

/// Sets the similarity threshold and returns the value now in effect.
fn fn_set_limit(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let value = f32(value)?;
  ensure_unit_interval(value, GUC_SIM)?;
  // Normalize negative zero so the stored GUC text and return value use `0.0`.
  let value = if value == 0.0 { 0.0 } else { value };
  let mut buffer = ZmijBuffer::new();
  host.set_guc(GUC_SIM, buffer.format_finite(value));
  Ok(OwnedDatum::Float4(value))
}
