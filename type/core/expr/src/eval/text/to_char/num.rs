//! Numeric `to_char` templates.

use anydb_base::SqlDecimal;
use itoa::Buffer as ItoaBuffer;

use crate::eval::format_core::{
  NumToken, ROMAN_OVERFLOW, int_value, num_token_li, ordinal_suffix, overflow_text, roman_numeral,
  write_leading_sign, write_sign,
};

/// Renders one PostgreSQL numeric template.
pub(crate) fn render_numeric_value(value: &SqlDecimal, fmt: &str) -> String {
  if value.is_nan() {
    return String::from("NaN");
  }
  if value.is_infinite() {
    return if value.is_negative() {
      String::from("-Infinity")
    } else {
      String::from("Infinity")
    };
  }
  let token_li = num_token_li(fmt);
  let fill = token_li.contains(&NumToken::Fill);
  let mut pre_slot_cnt = 0usize;
  let mut post_slot_cnt = 0usize;
  let mut after_decimal = false;
  let mut first_digit = None;
  let mut first_sign = None;
  for (index, token) in token_li.iter().enumerate() {
    match token {
      NumToken::Digit(_) => {
        first_digit.get_or_insert(index);
        if after_decimal {
          post_slot_cnt += 1;
        } else {
          pre_slot_cnt += 1;
        }
      }
      NumToken::Decimal => after_decimal = true,
      NumToken::Sign(_) => {
        first_sign.get_or_insert(index);
      }
      _ => {}
    }
  }
  let sign_prefix = matches!((first_sign, first_digit), (Some(sign), Some(digit)) if sign < digit);
  let sign_mode = token_li.iter().find_map(|token| match token {
    NumToken::Sign(mode) => Some(*mode),
    _ => None,
  });
  // An inline integer needs no `BigDecimal` conversion: format its magnitude
  // straight from the compact coefficient.
  let (negative, plain) = if let SqlDecimal::Small(small) = value
    && small.scale() == 0
  {
    let raw = small.coef();
    let mut buf = ItoaBuffer::new();
    (raw < 0, buf.format(raw.unsigned_abs()).to_owned())
  } else {
    let scale = i64::try_from(post_slot_cnt).unwrap_or(i64::MAX);
    let rounded = value.round(scale);
    let negative = rounded.is_negative() && !rounded.is_zero();
    let Some(decimal) = rounded.abs_val().to_big_decimal() else {
      return String::new();
    };
    (negative, decimal.to_plain_string())
  };
  let (int_raw, frac_raw) = plain
    .split_once('.')
    .map_or((plain.as_str(), ""), |(int, frac)| (int, frac));
  let int_norm = int_raw.trim_start_matches('0');
  let int_norm = if int_norm.is_empty() { "0" } else { int_norm };
  // `RN`/`rn` have no digit slot, so the pre-decimal width cannot bound them.
  let has_digit_slot = token_li
    .iter()
    .any(|token| matches!(token, NumToken::Digit(_)));
  if has_digit_slot && int_norm != "0" && int_norm.len() > pre_slot_cnt {
    return overflow_text(pre_slot_cnt, post_slot_cnt);
  }
  let mut frac = String::with_capacity(post_slot_cnt.max(frac_raw.len()));
  frac.push_str(frac_raw);
  while frac.len() < post_slot_cnt {
    frac.push('0');
  }
  frac.truncate(post_slot_cnt);

  let decimal_pos = token_li
    .iter()
    .position(|token| *token == NumToken::Decimal);
  // PostgreSQL suppresses the integer zero of a fractional value unless the
  // template forces it with a `0` placeholder (`to_char(0.5, '9.9')` -> '  .5').
  let has_int_zero_slot = token_li
    .iter()
    .take(decimal_pos.unwrap_or(token_li.len()))
    .any(|token| *token == NumToken::Digit(b'0'));
  let suppress_int_zero = post_slot_cnt > 0 && int_norm == "0" && !has_int_zero_slot;
  // Indexes are digit slots after the decimal point, not token positions.
  let mut post_zero_last = None;
  if let Some(start) = decimal_pos {
    let mut slot = 0_usize;
    for token in &token_li[start + 1..] {
      match token {
        NumToken::Digit(b'0') => {
          post_zero_last = Some(slot);
          slot += 1;
        }
        NumToken::Digit(_) => slot += 1,
        NumToken::Decimal => break,
        _ => {}
      }
    }
  }
  let post_end = if fill {
    let nonzero = frac
      .bytes()
      .rposition(|byte| byte != b'0')
      .map_or(0, |i| i + 1);
    let zero_slot_cnt = post_zero_last.map_or(0, |i| i + 1);
    nonzero.max(zero_slot_cnt)
  } else {
    post_slot_cnt
  };

  let lead = pre_slot_cnt.saturating_sub(int_norm.len());
  // PostgreSQL fills every pre-decimal slot from the first `0` placeholder
  // rightward with zeros, and writes the sign just before that run.
  let mut zero_start = None;
  let mut pre_seen = 0usize;
  for token in token_li
    .iter()
    .take_while(|token| **token != NumToken::Decimal)
  {
    match *token {
      NumToken::Digit(b'0') => {
        zero_start = Some(pre_seen);
        break;
      }
      NumToken::Digit(_) => pre_seen += 1,
      _ => {}
    }
  }
  let sign_slot = zero_start.map_or(lead, |start| start.min(lead));
  let mut pre_index = 0usize;
  let mut post_index = 0usize;
  let mut digit_started = false;
  let mut int_written = false;
  let mut decimal_seen = false;
  let mut out = String::with_capacity(fmt.len() + 8);
  for token in &token_li {
    match *token {
      NumToken::Fill => {}
      NumToken::Literal(ch) => out.push(ch),
      NumToken::Digit(_) => {
        if decimal_seen {
          if post_index < post_end {
            let digit = frac.as_bytes().get(post_index).copied().unwrap_or(b'0');
            out.push(char::from(digit));
          }
          post_index += 1;
        } else {
          if !digit_started && pre_index == sign_slot {
            write_leading_sign(&mut out, sign_mode, sign_prefix, negative, fill);
            digit_started = true;
          }
          if pre_index < lead {
            if zero_start.is_some_and(|start| pre_index >= start) {
              out.push('0');
              int_written = true;
            } else if !fill {
              out.push(' ');
            }
          } else {
            if suppress_int_zero {
              if !fill {
                out.push(' ');
              }
            } else {
              let slot = pre_index.saturating_sub(lead);
              let digit = int_norm.as_bytes().get(slot).copied().unwrap_or(b'0');
              out.push(char::from(digit));
              int_written = true;
            }
          }
          pre_index += 1;
        }
      }
      NumToken::Decimal => {
        if post_slot_cnt > 0 {
          out.push('.');
        }
        decimal_seen = true;
      }
      NumToken::Group => {
        if decimal_seen || int_written {
          out.push(',');
        } else if !fill {
          out.push(' ');
        }
      }
      NumToken::Currency => out.push('$'),
      NumToken::Sign(mode) => write_sign(&mut out, Some(mode), sign_prefix, negative, fill),
      NumToken::Ordinal(upper) => {
        if !negative {
          out.push_str(ordinal_suffix(int_value(int_norm), upper));
        }
      }
      NumToken::Roman(upper) => {
        if negative {
          out.push_str(ROMAN_OVERFLOW);
        } else {
          out.push_str(&roman_numeral(int_norm, upper));
        }
      }
    }
  }
  out
}
