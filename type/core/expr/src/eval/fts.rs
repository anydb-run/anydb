//! Full-text search scalar built-in evaluation.

use anydb_base::Datum;
use fts_kernel::{
  TsConfig, TsQuery, TsVector, eval_tsvector_match, parse_or_build_query, parse_or_tokenize_vector,
  phraseto_tsquery, plainto_tsquery, to_tsquery, to_tsvector, ts_rank, ts_rank_cd,
  websearch_to_tsquery,
};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_text, type_name},
};
use crate::{
  error::{ArgLenData, Error, Result, TypeMismatchData},
  func::FuncId,
};

/// Evaluates one full-text built-in function.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::TsvectorMatch => {
      check_arg_range(id, arg_li, 2, 2)?;
      let left = arg(arg_li, 0, id)?;
      let right = arg(arg_li, 1, id)?;
      if let (Datum::Text(l), Datum::Text(r)) = (left, right) {
        return Ok(Datum::Bool(eval_tsvector_match(l, r)?));
      }
      let (vector, _) = extract_tsvector(left)?;
      let Some(query) = extract_tsquery(right)? else {
        return Ok(Datum::Bool(false));
      };
      Ok(Datum::Bool(query.matches(&vector)))
    }
    FuncId::ToTsvector => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = to_tsvector(text, cfg).to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::ToTsquery => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = to_tsquery(text, cfg)?.to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::PlaintoTsquery => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = plainto_tsquery(text, cfg)?.to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::PhrasetoTsquery => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = phraseto_tsquery(text, cfg)?.to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::WebsearchToTsquery => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = websearch_to_tsquery(text, cfg)?.to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::TsRank | FuncId::TsRankCd => {
      check_arg_range(id, arg_li, 2, 3)?;
      let left = arg(arg_li, 0, id)?;
      let right = arg(arg_li, 1, id)?;
      // PostgreSQL accepts a 0..=31 normalization bitmask; the shared kernel
      // does not model those weightings, so a non-zero flag is rejected rather
      // than silently ignored.
      if let Some(normalization) = arg_li.get(2).copied() {
        let flag = super::op::as_i64(normalization)?;
        if !(0..=31).contains(&flag) {
          return Err(Error::InvalidArgument(
            "ts_rank normalization must be between 0 and 31",
          ));
        }
        if flag != 0 {
          return Err(Error::InvalidArgument(
            "ts_rank normalization flags are not supported",
          ));
        }
      }
      let Some(query) = extract_tsquery(right)? else {
        return Ok(Datum::Float8(0.0));
      };
      let (vector, _) = extract_tsvector(left)?;
      let score = if id == FuncId::TsRankCd {
        ts_rank_cd(&query, &vector)
      } else {
        ts_rank(&query, &vector)
      };
      Ok(Datum::Float8(f64::from(score)))
    }
    FuncId::Setweight => {
      check_arg_range(id, arg_li, 2, 2)?;
      let (vector, native) = extract_tsvector(arg(arg_li, 0, id)?)?;
      let label = as_text(arg(arg_li, 1, id)?)?;
      let &[weight] = label.as_bytes() else {
        return Err(Error::InvalidArgument(
          "setweight label must be A, B, C, or D",
        ));
      };
      if !matches!(weight, b'A'..=b'D' | b'a'..=b'd') {
        return Err(Error::InvalidArgument(
          "setweight label must be A, B, C, or D",
        ));
      }
      let out = vector.setweight(weight)?;
      encode_vector_result(out, native, ctx)
    }
    FuncId::Strip => {
      check_arg_range(id, arg_li, 1, 1)?;
      let (vector, native) = extract_tsvector(arg(arg_li, 0, id)?)?;
      let out = vector.strip();
      encode_vector_result(out, native, ctx)
    }
    FuncId::TsvectorConcat => {
      check_arg_range(id, arg_li, 2, 2)?;
      let (left, left_native) = extract_tsvector(arg(arg_li, 0, id)?)?;
      let (right, right_native) = extract_tsvector(arg(arg_li, 1, id)?)?;
      let out = left.concat(right);
      encode_vector_result(out, left_native || right_native, ctx)
    }
    _ => Err(Error::InvalidArgument("unsupported full-text function")),
  }
}

/// Decodes a native `TsVectorRef` or parses text into [`TsVector`].
///
/// Returns whether the input arrived as a native `Datum::TsVector`.
fn extract_tsvector(datum: Datum<'_>) -> Result<(TsVector, bool)> {
  match datum {
    Datum::TsVector(view) => Ok((TsVector::decode(view.as_bytes())?, true)),
    Datum::Text(raw) => Ok((parse_or_tokenize_vector(raw, TsConfig::Auto), false)),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "tsvector",
      actual: type_name(other),
    }))),
  }
}

/// Decodes a native `TsQueryRef` or parses text into [`TsQuery`].
///
/// Returns `Ok(None)` for whitespace-only text so empty queries evaluate to
/// `false` / `0.0` matching `eval_tsvector_match`.
fn extract_tsquery(datum: Datum<'_>) -> Result<Option<TsQuery>> {
  match datum {
    Datum::TsQuery(view) => Ok(Some(TsQuery::decode(view.as_bytes())?)),
    Datum::Text(raw) => {
      if raw.trim().is_empty() {
        Ok(None)
      } else {
        Ok(Some(parse_or_build_query(raw, TsConfig::Auto)?))
      }
    }
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "tsquery",
      actual: type_name(other),
    }))),
  }
}

/// Returns a native `Datum::TsVector` when inputs are native, or `Datum::Text` otherwise.
fn encode_vector_result<'a>(
  vector: TsVector,
  native: bool,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if native {
    let encoded = vector.encode()?;
    Ok(Datum::TsVector(ctx.alloc_tsvector_owned(encoded)?))
  } else {
    Ok(Datum::Text(ctx.alloc_text_owned(vector.to_string())))
  }
}

/// Parses `[config,] text` arguments using `TsConfig::Auto` when omitted.
fn parse_cfg_and_text<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<(TsConfig, &'a str)> {
  check_arg_range(id, arg_li, 1, 2)?;
  if let (Some(cfg_datum), Some(text_datum)) = (arg_li.first().copied(), arg_li.get(1).copied()) {
    let cfg_name = as_text(cfg_datum)?.trim();
    let cfg = TsConfig::from_name(cfg_name)
      .ok_or(Error::InvalidArgument("unknown text search configuration"))?;
    return Ok((cfg, as_text(text_datum)?));
  }
  Ok((TsConfig::Auto, as_text(arg(arg_li, 0, id)?)?))
}

/// Checks inclusive argument count bounds.
fn check_arg_range(id: FuncId, arg_li: &[Datum<'_>], min: usize, max: usize) -> Result<()> {
  if arg_li.len() < min || arg_li.len() > max {
    return Err(Error::ArgLen(Box::new(ArgLenData {
      name: id.sql_name(),
      expected: if arg_li.len() < min { min } else { max },
      actual: arg_li.len(),
    })));
  }
  Ok(())
}
