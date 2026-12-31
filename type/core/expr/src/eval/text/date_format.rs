//! MariaDB `DATE_FORMAT(datetime, format)` built-in.

use anydb_base::Datum;

use super::super::{
  EvalCtx,
  format_core::{CivilStamp, day_name, hour12, month_name, push_num},
  op::{as_text, cast_to_timestamp},
};
use crate::error::Result;

/// Formats a temporal value (or ISO date/timestamp text) using MariaDB `%` specifiers.
pub(crate) fn date_format<'a>(
  value: Datum<'a>,
  format: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let fmt = as_text(format)?;
  let stamp = cast_to_timestamp(value)?;
  let part = CivilStamp::from_utc(stamp);
  let out = render_format(&part, fmt);
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

fn render_format(part: &CivilStamp, fmt: &str) -> String {
  let mut out = String::with_capacity(fmt.len() + 8);
  let mut chars = fmt.chars();
  while let Some(ch) = chars.next() {
    if ch != '%' {
      out.push(ch);
      continue;
    }
    let Some(spec) = chars.next() else {
      out.push('%');
      break;
    };
    match spec {
      'Y' => push_num(&mut out, u32::try_from(part.year).unwrap_or(0), 4, false),
      'y' => push_num(
        &mut out,
        u32::try_from(part.year.rem_euclid(100)).unwrap_or(0),
        2,
        false,
      ),
      'm' => push_num(&mut out, part.month, 2, false),
      'c' => push_num(&mut out, part.month, 1, true),
      'd' => push_num(&mut out, part.day, 2, false),
      'e' => push_num(&mut out, part.day, 1, true),
      'H' => push_num(&mut out, part.hour, 2, false),
      'k' => push_num(&mut out, part.hour, 1, true),
      'h' | 'I' => push_num(&mut out, hour12(part.hour), 2, false),
      'l' => push_num(&mut out, hour12(part.hour), 1, true),
      'i' => push_num(&mut out, part.minute, 2, false),
      's' | 'S' => push_num(&mut out, part.second, 2, false),
      'f' => push_num(&mut out, part.micro, 6, false),
      'p' => out.push_str(if part.hour < 12 { "AM" } else { "PM" }),
      'T' => push_hms(&mut out, part.hour, part.minute, part.second),
      'r' => {
        push_hms(&mut out, hour12(part.hour), part.minute, part.second);
        out.push(' ');
        out.push_str(if part.hour < 12 { "AM" } else { "PM" });
      }
      'W' => out.push_str(day_name(part.weekday, false)),
      'a' => out.push_str(day_name(part.weekday, true)),
      'M' => out.push_str(month_name(part.month, false)),
      'b' => out.push_str(month_name(part.month, true)),
      'j' => push_num(&mut out, part.day_of_year, 3, false),
      'w' => push_num(&mut out, part.weekday.saturating_sub(1), 1, true),
      other => out.push(other),
    }
  }
  out
}

fn push_hms(out: &mut String, hour: u32, minute: u32, second: u32) {
  push_num(out, hour, 2, false);
  out.push(':');
  push_num(out, minute, 2, false);
  out.push(':');
  push_num(out, second, 2, false);
}
