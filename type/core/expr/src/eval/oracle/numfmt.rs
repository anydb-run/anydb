//! Oracle numeric format masks for `TO_CHAR` and `TO_NUMBER`.

use anydb_base::SqlDecimal;

use crate::{
  error::{Error, InvalidTextData, Result},
  eval::format_core::{NumToken, SignMode, num_token_li},
  text,
};

/// Largest fraction width that still fits a `u64` and an `f64` scale factor.
const MAX_SCALE: usize = 18;

/// Strips an Oracle numeric mask from the input text.
pub(super) fn clean_number(source: &str, format: &str) -> Result<String> {
  let invalid = || {
    Error::InvalidText(Box::new(InvalidTextData {
      ty: "number",
      value: source.to_owned(),
    }))
  };
  let mut group_seen = false;
  let mut has_currency = false;
  let mut has_s = false;
  for ch in format.chars() {
    match ch {
      'G' | 'g' | ',' => group_seen = true,
      '$' | 'L' | 'l' => has_currency = true,
      'S' | 's' => has_s = true,
      // `F`/`f` are consumed by the `FM` prefix; `M`/`I`/`P`/`R` cover `MI`/`PR`.
      '9' | '0' | 'D' | 'd' | '.' | 'M' | 'm' | 'I' | 'i' | 'P' | 'p' | 'R' | 'r' | 'F' | 'f'
      | ' ' => {}
      _ => return Err(Error::InvalidArgument("unsupported number format")),
    }
  }
  let has_pr = format
    .as_bytes()
    .windows(2)
    .any(|w| w.eq_ignore_ascii_case(b"PR"));
  let has_mi = format
    .as_bytes()
    .windows(2)
    .any(|w| w.eq_ignore_ascii_case(b"MI"));

  let mut negative = false;
  let mut sign_seen = false;
  let mut currency_seen = false;
  let mut body = source.trim();
  if has_pr
    && let Some(inner) = body
      .strip_prefix('<')
      .and_then(|rest| rest.strip_suffix('>'))
  {
    negative = true;
    sign_seen = true;
    body = inner.trim();
  }
  if !sign_seen {
    // Allow leading currency before or after an optional leading sign.
    loop {
      body = body.trim_start();
      if has_currency
        && !currency_seen
        && let Some(rest) = body.strip_prefix('$')
      {
        currency_seen = true;
        body = rest;
        continue;
      }
      if !sign_seen {
        if let Some(rest) = body.strip_prefix('-') {
          negative = true;
          sign_seen = true;
          body = rest;
          continue;
        }
        if let Some(rest) = body.strip_prefix('+') {
          sign_seen = true;
          body = rest;
          continue;
        }
      }
      break;
    }
  } else if has_currency
    && !currency_seen
    && let Some(rest) = body.strip_prefix('$')
  {
    currency_seen = true;
    body = rest;
  }
  body = body.trim_start();
  if !sign_seen && (has_mi || has_s) {
    if let Some(rest) = body.strip_suffix('-') {
      negative = true;
      body = rest.trim_end();
    } else if let Some(rest) = body.strip_suffix('+') {
      body = rest.trim_end();
    }
  }

  let mut out = String::with_capacity(body.len() + 1);
  if negative {
    out.push('-');
  }
  let mut decimal_seen = false;
  let mut digit_seen = false;
  for ch in body.chars() {
    if ch.is_ascii_digit() {
      digit_seen = true;
      out.push(ch);
    } else if ch == '.' && !decimal_seen {
      decimal_seen = true;
      out.push('.');
    } else if group_seen && (ch == ',' || ch == ' ') {
      continue;
    } else {
      // Any undeclared sign, currency, or non-mask character is invalid.
      return Err(invalid());
    }
  }
  if !digit_seen {
    return Err(invalid());
  }
  Ok(out)
}

/// Renders one numeric value under an Oracle format mask.
///
/// The value is rounded with the same decimal kernel as PostgreSQL `round`, so
/// an arbitrary-precision input keeps every integer digit instead of passing
/// through `f64`.
pub(super) fn render_numeric(value: &SqlDecimal, format: &str) -> Result<String> {
  let mut int_place = Vec::new();
  let mut frac_place = Vec::new();
  let mut after_decimal = false;
  let mut group = false;
  let mut currency = false;
  let mut sign_left = false;
  let mut sign_right = false;
  let mut mi = false;
  let mut pr = false;
  let mut fill = false;
  for token in num_token_li(format) {
    match token {
      NumToken::Fill => fill = true,
      NumToken::Digit(ch) => {
        if after_decimal {
          frac_place.push(ch);
        } else {
          int_place.push(ch);
        }
      }
      NumToken::Decimal => after_decimal = true,
      NumToken::Group => group = true,
      NumToken::Currency => currency = true,
      NumToken::Sign(mode) => match mode {
        // Oracle reads `MI` and `PR` as suffix directives without a moving
        // sign column, unlike the PostgreSQL `S` family.
        SignMode::Mi => mi = true,
        SignMode::Pr => pr = true,
        SignMode::S => {
          if int_place.is_empty() && frac_place.is_empty() {
            sign_left = true;
          } else {
            sign_right = true;
          }
        }
        // Keep the legacy per-character reading of `SG` and `PL`.
        SignMode::Sg => {
          if int_place.is_empty() && frac_place.is_empty() {
            sign_left = true;
          } else {
            sign_right = true;
          }
          group = true;
        }
        SignMode::Pl => {
          pr = true;
          currency = true;
        }
      },
      // Oracle accepts the `M`/`P` and `$` spellings that PostgreSQL only
      // recognizes as literals; they still drive the same sign and currency
      // flags here.
      NumToken::Literal('$') => currency = true,
      NumToken::Literal('M' | 'm') => mi = true,
      NumToken::Literal('P' | 'p') => pr = true,
      NumToken::Literal(_) | NumToken::Ordinal(_) | NumToken::Roman(_) => {}
    }
  }
  if format.len() > text::MAX_RESULT {
    return Err(Error::InvalidArgument("text result is too large"));
  }
  if !value.is_finite() {
    return Ok(match value {
      nan if nan.is_nan() => String::from("NaN"),
      neg if neg.is_negative() => String::from("-Infinity"),
      _ => String::from("Infinity"),
    });
  }
  // The fraction width is bounded by the format and the remaining result
  // budget.
  let budget = text::MAX_RESULT
    .saturating_sub(format.len())
    .saturating_sub(format.len() / 2)
    .saturating_sub(32);
  let scale = frac_place.len().min(MAX_SCALE).min(budget);
  let rounded = value.round(i64::try_from(scale).unwrap_or(0));
  let negative = rounded.is_negative() && !rounded.is_zero();
  let rendered = rounded.to_string();
  let body = rendered.strip_prefix('-').unwrap_or(&rendered);
  let (int_raw, frac_raw) = body.split_once('.').unwrap_or((body, ""));
  let zero_int = int_raw.bytes().all(|digit| digit == b'0');
  let int_text = if zero_int && int_place.is_empty() {
    String::new()
  } else {
    int_raw.to_owned()
  };
  let width = int_place.len();
  let pad = if int_place.contains(&b'0') { '0' } else { ' ' };
  let mut body = String::with_capacity(format.len() + 8);
  for _ in int_text.len()..width {
    body.push(pad);
  }
  body.push_str(&int_text);
  if group {
    body = group_digits(&body);
  }
  let mut out = String::with_capacity(format.len() + 8);
  let sign = if negative { '-' } else { '+' };
  if currency {
    out.push('$');
  }
  if sign_left {
    out.push(sign);
  } else if !mi && !pr && !(fill && !negative) {
    out.push(if negative { '-' } else { ' ' });
  }
  if pr && negative {
    out.push('<');
  }
  if fill {
    body = body.trim_start().trim_end().to_owned();
  }
  out.push_str(body.trim_end());
  if scale > 0 {
    out.push('.');
    let mut frac = String::with_capacity(scale);
    for index in 0..scale {
      frac.push(
        frac_raw
          .as_bytes()
          .get(index)
          .map_or('0', |digit| *digit as char),
      );
    }
    if fill {
      let trimmed = frac.trim_end_matches('0');
      out.push_str(if trimmed.is_empty() { "0" } else { trimmed });
    } else {
      out.push_str(&frac);
    }
  }
  if sign_right {
    out.push(sign);
  }
  if mi && !(fill && !negative) {
    out.push(if negative { '-' } else { ' ' });
  }
  if pr {
    if negative {
      out.push('>');
    } else {
      out.push(' ');
    }
  }
  if out.len() > text::MAX_RESULT {
    return Err(Error::InvalidArgument("text result is too large"));
  }
  Ok(out)
}

/// Inserts a thousands separator every three digits.
fn group_digits(body: &str) -> String {
  let mut out = String::with_capacity(body.len() + body.len() / 3);
  let digit_li: Vec<char> = body.chars().filter(|ch| ch.is_ascii_digit()).collect();
  let lead = body.len().saturating_sub(digit_li.len());
  for _ in 0..lead {
    out.push(' ');
  }
  for (index, ch) in digit_li.iter().enumerate() {
    if index > 0 && (digit_li.len() - index) % 3 == 0 {
      out.push(',');
    }
    out.push(*ch);
  }
  out
}
