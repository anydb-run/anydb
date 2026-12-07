//! Oracle numeric format masks for `TO_CHAR` and `TO_NUMBER`.

use itoa::Buffer;

use crate::{
  error::{Error, Result},
  text,
};

/// Largest fraction width that still fits a `u64` and an `f64` scale factor.
const MAX_SCALE: usize = 18;

/// Strips an Oracle numeric mask from the input text.
pub(super) fn clean_number(source: &str, format: &str) -> Result<String> {
  let mut negative = false;
  let mut body = source.trim();
  if body.starts_with('<') && body.ends_with('>') {
    negative = true;
    body = &body[1..body.len().saturating_sub(1)];
  }
  if let Some(rest) = body.strip_suffix('-') {
    negative = true;
    body = rest;
  }
  if let Some(rest) = body.strip_prefix('+') {
    body = rest;
  }
  if let Some(rest) = body.strip_prefix('-') {
    negative = true;
    body = rest;
  }
  let mut group_seen = false;
  for ch in format.chars() {
    match ch {
      'G' | 'g' | ',' => group_seen = true,
      // `F`/`f` are consumed by the `FM` prefix and `l` is the lower-case
      // currency symbol; none of them carry a value when cleaning the input.
      '9' | '0' | 'D' | 'd' | '.' | 'S' | 's' | 'M' | 'm' | 'I' | 'i' | 'P' | 'p' | 'R' | 'r'
      | '$' | 'L' | 'l' | 'F' | 'f' | ' ' => {}
      _ => return Err(Error::InvalidArgument("unsupported number format")),
    }
  }
  let mut out = String::with_capacity(body.len() + 1);
  if negative {
    out.push('-');
  }
  for ch in body.chars() {
    if group_seen && (ch == ',' || ch == ' ') {
      continue;
    }
    if ch.is_ascii_digit() || ch == '.' {
      out.push(ch);
    }
  }
  Ok(out)
}

/// Renders one numeric value under an Oracle format mask.
pub(super) fn render_numeric(value: f64, format: &str) -> Result<String> {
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
  let mut char_iter = format.chars().peekable();
  while let Some(ch) = char_iter.next() {
    match ch {
      'F' | 'f'
        if char_iter
          .peek()
          .is_some_and(|next| *next == 'M' || *next == 'm') =>
      {
        char_iter.next();
        fill = true;
      }
      '9' | '0' => {
        if after_decimal {
          frac_place.push(ch);
        } else {
          int_place.push(ch);
        }
      }
      'D' | 'd' | '.' => after_decimal = true,
      'G' | 'g' | ',' => group = true,
      'S' | 's' => {
        if int_place.is_empty() && frac_place.is_empty() {
          sign_left = true;
        } else {
          sign_right = true;
        }
      }
      'M' | 'm' => mi = true,
      'P' | 'p' => pr = true,
      '$' | 'L' => currency = true,
      _ => {}
    }
  }
  if !value.is_finite() {
    return Ok(match value {
      nan if nan.is_nan() => String::from("NaN"),
      inf if inf.is_sign_negative() => String::from("-Infinity"),
      _ => String::from("Infinity"),
    });
  }
  if format.len() > text::MAX_RESULT {
    return Err(Error::InvalidArgument("text result is too large"));
  }
  let negative = value.is_sign_negative() && value != 0.0;
  // The fraction width is bounded by the format, the `u64` used to carry the
  // digits, and the remaining result budget.
  let budget = text::MAX_RESULT
    .saturating_sub(format.len())
    .saturating_sub(format.len() / 2)
    .saturating_sub(32);
  let scale = frac_place.len().min(MAX_SCALE).min(budget);
  let factor = 10_f64.powi(i32::try_from(scale).unwrap_or(0));
  let scaled = value.abs() * factor;
  let rounded = if scaled.is_finite() {
    scaled.round() / factor
  } else {
    value.abs()
  };
  let integer = rounded.trunc();
  let fraction = ((rounded - integer) * factor).round() as u64;
  // A value below one still owns the units slot, so a mask with an integer
  // placeholder renders `0` instead of collapsing to an empty string.
  let int_text = if integer < 1.0 {
    if int_place.is_empty() {
      String::new()
    } else {
      String::from("0")
    }
  } else {
    let mut buf = Buffer::new();
    buf.format(integer as u64).to_owned()
  };
  let width = int_place.len();
  let pad = if int_place.contains(&'0') { '0' } else { ' ' };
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
    let frac = format!("{fraction:0scale$}");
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
