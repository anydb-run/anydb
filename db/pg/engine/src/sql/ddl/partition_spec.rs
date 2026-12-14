//! Partition clause and bound parsing.

use anydb_partition::{FloatKey, ValueKind};

use super::prelude::*;
use crate::tier2::parse_decimal_key;

pub(super) fn strip_partition_by(raw: &str) -> &str {
  let upper = raw.to_ascii_uppercase();
  upper
    .find("PARTITION BY")
    .map_or(raw, |pos| raw[..pos].trim())
}

pub(super) fn balanced_paren_inner(raw: &str) -> Option<&str> {
  let open = raw.find('(')?;
  let mut depth = 0_usize;
  let mut in_quote = false;
  for (offset, ch) in raw[open..].char_indices() {
    match ch {
      '\'' => in_quote = !in_quote,
      '(' if !in_quote => depth += 1,
      ')' if !in_quote => {
        depth = depth.saturating_sub(1);
        if depth == 0 {
          return Some(&raw[open + 1..open + offset]);
        }
      }
      _ => {}
    }
  }
  None
}

pub(super) type PartitionSpec = (String, String, Option<u32>);

pub(super) fn parse_partition_by(raw: &str) -> Option<PartitionSpec> {
  let upper = raw.to_ascii_uppercase();
  let pos = upper.find("PARTITION BY")?;
  let rest = raw[pos + "PARTITION BY".len()..].trim();
  let strategy_end = rest.find('(')?;
  let strategy = rest[..strategy_end].trim().to_ascii_uppercase();
  let key_col_li = balanced_paren_inner(rest)?.trim().to_owned();
  let after_paren = rest[strategy_end + 1 + key_col_li.len()..].to_ascii_uppercase();
  let modulus = after_paren.find("PARTITIONS").and_then(|p| {
    after_paren[p + "PARTITIONS".len()..]
      .trim()
      .trim_end_matches(';')
      .split_whitespace()
      .next()?
      .parse::<u32>()
      .ok()
  });
  Some((strategy, key_col_li, modulus))
}

pub(super) fn parse_partition_of(raw: &str) -> Option<(String, String, String)> {
  let upper = raw.to_ascii_uppercase();
  let part_of = upper.find("PARTITION OF")?;
  let head = raw[..part_of].trim();
  let child_name = clean_ident(head.split_whitespace().last()?);
  let after = raw[part_of + "PARTITION OF".len()..].trim();
  let after_upper = after.to_ascii_uppercase();
  let (parent_part, bound_part) = if let Some(fv) = after_upper.find("FOR VALUES") {
    (&after[..fv], &after[fv + "FOR VALUES".len()..])
  } else {
    let def = after_upper.find("DEFAULT")?;
    (&after[..def], "DEFAULT")
  };
  let parent_head = parent_part.split('(').next().unwrap_or(parent_part);
  let parent_name = clean_ident(parent_head.trim());
  Some((child_name, parent_name, bound_part.trim().to_owned()))
}

pub(super) fn parse_part_bound_for(raw: &str, key_kind_li: &[ValueKind]) -> PgResult<PartBound> {
  let upper = raw.to_ascii_uppercase();
  if upper.trim() == "DEFAULT" {
    return Ok(PartBound::Default);
  }
  if upper.starts_with("IN") {
    let inner = balanced_paren_inner(raw)
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing IN (...)"))?;
    let mut tuple_li = Vec::new();
    for tok in inner.split(',') {
      let kind = key_kind_li.first().copied();
      tuple_li.push(vec![parse_part_value_for(tok, kind)?]);
    }
    return Ok(PartBound::List { value_li: tuple_li });
  }
  if upper.contains("FROM") && upper.contains("TO") {
    let from_pos = upper
      .find("FROM")
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "FROM"))?;
    let to_pos = upper
      .find("TO")
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "TO"))?;
    let lower_raw = raw[from_pos + 4..to_pos].trim();
    let lower_inner = balanced_paren_inner(lower_raw).unwrap_or(lower_raw).trim();
    let upper_raw = raw[to_pos + 2..].trim();
    let upper_inner = balanced_paren_inner(upper_raw).unwrap_or(upper_raw).trim();
    let mut lower = Vec::new();
    for (idx, tok) in lower_inner.split(',').enumerate() {
      lower.push(parse_bound_value_for(tok, key_kind_li.get(idx).copied())?);
    }
    let mut upper_val = Vec::new();
    for (idx, tok) in upper_inner.split(',').enumerate() {
      upper_val.push(parse_bound_value_for(tok, key_kind_li.get(idx).copied())?);
    }
    return Ok(PartBound::Range {
      lower,
      upper: upper_val,
    });
  }
  if upper.contains("WITH") && upper.contains("MODULUS") && upper.contains("REMAINDER") {
    let mod_pos = upper.find("MODULUS").unwrap_or(0) + 7;
    let rem_pos = upper.find("REMAINDER").unwrap_or(0) + 9;
    let modulus = raw[mod_pos..]
      .split(|c: char| !c.is_ascii_digit())
      .find(|s| !s.is_empty())
      .and_then(|s| s.parse::<u32>().ok())
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid MODULUS"))?;
    let remainder = raw[rem_pos..]
      .split(|c: char| !c.is_ascii_digit())
      .find(|s| !s.is_empty())
      .and_then(|s| s.parse::<u32>().ok())
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid REMAINDER"))?;
    return Ok(PartBound::Hash { modulus, remainder });
  }
  Err(pg_error(
    SQLSTATE_SYNTAX_ERROR,
    "unsupported partition bound",
  ))
}

pub(super) fn parse_part_value_for(tok: &str, kind: Option<ValueKind>) -> PgResult<PartValue> {
  let t = tok.trim();
  let quoted = t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2;
  let unquoted = if quoted { &t[1..t.len() - 1] } else { t };
  if !quoted && unquoted.eq_ignore_ascii_case("NULL") {
    return Ok(PartValue::Null);
  }
  match kind {
    Some(ValueKind::Bool) => {
      if unquoted.eq_ignore_ascii_case("TRUE") || unquoted.eq_ignore_ascii_case("T") {
        return Ok(PartValue::Bool(true));
      }
      if unquoted.eq_ignore_ascii_case("FALSE") || unquoted.eq_ignore_ascii_case("F") {
        return Ok(PartValue::Bool(false));
      }
      Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid boolean partition bound literal \"{t}\""),
      ))
    }
    Some(ValueKind::Int) => unquoted.parse::<i64>().map(PartValue::Int).map_err(|_| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid integer partition bound literal \"{t}\""),
      )
    }),
    Some(ValueKind::Uint) => unquoted.parse::<u64>().map(PartValue::Uint).map_err(|_| {
      pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid unsigned integer partition bound literal \"{t}\""),
      )
    }),
    Some(ValueKind::Float) => unquoted
      .parse::<f64>()
      .map(|v| PartValue::Float(FloatKey::new(v)))
      .map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("invalid float partition bound literal \"{t}\""),
        )
      }),
    Some(ValueKind::Decimal) => parse_decimal_key(unquoted)
      .map(PartValue::Decimal)
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("invalid decimal partition bound literal \"{t}\""),
        )
      }),
    Some(ValueKind::Text) => Ok(PartValue::Text(LocalHipStr::from(unquoted))),
    Some(ValueKind::Bytes) => Ok(PartValue::Bytes(unquoted.as_bytes().to_vec().into())),
    Some(ValueKind::Null) | None => {
      if quoted {
        return Ok(PartValue::Text(LocalHipStr::from(unquoted)));
      }
      if t.eq_ignore_ascii_case("TRUE") {
        return Ok(PartValue::Bool(true));
      }
      if t.eq_ignore_ascii_case("FALSE") {
        return Ok(PartValue::Bool(false));
      }
      if let Ok(n) = t.parse::<i64>() {
        return Ok(PartValue::Int(n));
      }
      Ok(PartValue::Text(LocalHipStr::from(t.trim_matches('\''))))
    }
  }
}

pub(super) fn parse_bound_value_for(tok: &str, kind: Option<ValueKind>) -> PgResult<BoundValue> {
  let t = tok.trim();
  if t.eq_ignore_ascii_case("MINVALUE") {
    return Ok(BoundValue::Min);
  }
  if t.eq_ignore_ascii_case("MAXVALUE") {
    return Ok(BoundValue::Max);
  }
  Ok(BoundValue::Value(parse_part_value_for(t, kind)?))
}

pub(super) fn parse_added_col_name(lower: &str) -> String {
  let cleaned = lower
    .trim_start_matches("add column")
    .trim_start_matches("add")
    .trim_start()
    .trim_start_matches("if not exists")
    .trim();
  cleaned
    .split_whitespace()
    .next()
    .map(clean_ident)
    .unwrap_or_default()
}
