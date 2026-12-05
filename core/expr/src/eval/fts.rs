//! Full-text search scalar built-in evaluation.

use anydb_base::Datum;
use anydb_fts_core::{
  TsConfig, eval_tsvector_match, parse_or_build_query, parse_or_tokenize_vector, phraseto_tsquery,
  plainto_tsquery, to_tsquery, to_tsvector, ts_rank, ts_rank_cd, websearch_to_tsquery,
};

use super::{EvalCtx, func_call::arg, op::as_text};
use crate::{
  error::{Error, Result},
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
      let left = as_text(arg(arg_li, 0, id)?)?;
      let right = as_text(arg(arg_li, 1, id)?)?;
      Ok(Datum::Bool(eval_tsvector_match(left, right)?))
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
      let rendered = plainto_tsquery(text, cfg).to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::PhrasetoTsquery => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = phraseto_tsquery(text, cfg).to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::WebsearchToTsquery => {
      let (cfg, text) = parse_cfg_and_text(id, arg_li)?;
      let rendered = websearch_to_tsquery(text, cfg).to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    FuncId::TsRank | FuncId::TsRankCd => {
      check_arg_range(id, arg_li, 2, 3)?;
      let raw_vec = as_text(arg(arg_li, 0, id)?)?;
      let raw_query = as_text(arg(arg_li, 1, id)?)?;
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
      if raw_query.trim().is_empty() {
        return Ok(Datum::Float8(0.0));
      }
      let vector = parse_or_tokenize_vector(raw_vec, TsConfig::Auto);
      let query = parse_or_build_query(raw_query, TsConfig::Auto)?;
      let score = if id == FuncId::TsRankCd {
        ts_rank_cd(&query, &vector)
      } else {
        ts_rank(&query, &vector)
      };
      Ok(Datum::Float8(f64::from(score)))
    }
    FuncId::Setweight => {
      check_arg_range(id, arg_li, 2, 2)?;
      let raw = as_text(arg(arg_li, 0, id)?)?;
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
      let out = parse_or_tokenize_vector(raw, TsConfig::Auto).setweight(weight);
      Ok(Datum::Text(ctx.alloc_text_owned(out.to_string())))
    }
    FuncId::Strip => {
      check_arg_range(id, arg_li, 1, 1)?;
      let raw = as_text(arg(arg_li, 0, id)?)?;
      let out = parse_or_tokenize_vector(raw, TsConfig::Auto).strip();
      Ok(Datum::Text(ctx.alloc_text_owned(out.to_string())))
    }
    FuncId::TsvectorConcat => {
      check_arg_range(id, arg_li, 2, 2)?;
      let left = parse_or_tokenize_vector(as_text(arg(arg_li, 0, id)?)?, TsConfig::Auto);
      let right = parse_or_tokenize_vector(as_text(arg(arg_li, 1, id)?)?, TsConfig::Auto);
      Ok(Datum::Text(
        ctx.alloc_text_owned(left.concat(right).to_string()),
      ))
    }
    _ => Err(Error::InvalidArgument("unsupported full-text function")),
  }
}

/// Parses `[config,] text` arguments using `TsConfig::Auto` when omitted.
fn parse_cfg_and_text<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<(TsConfig, &'a str)> {
  check_arg_range(id, arg_li, 1, 2)?;
  if let (Some(cfg_datum), Some(text_datum)) = (arg_li.first().copied(), arg_li.get(1).copied()) {
    let cfg_name = as_text(cfg_datum)?;
    let cfg = TsConfig::from_name(pg_config_name(cfg_name))
      .ok_or(Error::InvalidArgument("unknown text search configuration"))?;
    return Ok((cfg, as_text(text_datum)?));
  }
  Ok((TsConfig::Auto, as_text(arg(arg_li, 0, id)?)?))
}

/// Strips the PostgreSQL `pg_catalog.` schema qualifier before the
/// engine-neutral configuration lookup.
fn pg_config_name(raw: &str) -> &str {
  let name = raw.trim();
  match name.as_bytes().get(..11) {
    Some(prefix) if prefix.eq_ignore_ascii_case(b"pg_catalog.") => &name[11..],
    _ => name,
  }
}

/// Checks inclusive argument count bounds.
fn check_arg_range(id: FuncId, arg_li: &[Datum<'_>], min: usize, max: usize) -> Result<()> {
  if arg_li.len() < min || arg_li.len() > max {
    return Err(Error::ArgLen {
      name: id.sql_name(),
      expected: if arg_li.len() < min { min } else { max },
      actual: arg_li.len(),
    });
  }
  Ok(())
}
