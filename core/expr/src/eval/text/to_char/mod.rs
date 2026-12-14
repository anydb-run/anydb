//! PostgreSQL `to_char` formatting templates.

use anydb_base::Datum;

use super::super::{
  EvalCtx,
  op::{is_numeric, to_numeric, type_name},
};
use crate::{
  error::{Error, Result, TypeMismatchData},
  text::datum_to_text,
};

mod num;
mod time;

use num::render_numeric_value;
use time::{date_stamp, render_temporal, stamp_part, time_part};

/// `to_char` with PostgreSQL date/time and numeric templates.
///
/// Temporal templates interpret `YYYY`, `MM`, `DD`, `HH24`, `MI`, `SS` and the
/// related PostgreSQL patterns; numeric templates interpret `9`, `0`, `.`,
/// `,`, `FM`, sign directives and quoted literals. Types that PostgreSQL does
/// not format fall back to their stable text rendering.
pub(crate) fn to_char<'a>(
  value: Datum<'a>,
  format: Option<Datum<'a>>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() || format.is_some_and(Datum::is_null) {
    return Ok(Datum::Null);
  }
  let text = match format {
    None => datum_to_text(value).ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "formattable",
      actual: type_name(value),
    })))?,
    Some(fmt) => {
      let fmt = fmt
        .as_text()
        .ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: "text",
          actual: type_name(fmt),
        })))?;
      format_value(value, fmt)?
    }
  };
  Ok(Datum::Text(ctx.alloc_text_owned(text)))
}

/// Formats one value with a template, falling back to plain text for types
/// without a PostgreSQL formatting template.
pub(crate) fn format_value(value: Datum<'_>, fmt: &str) -> Result<String> {
  match value {
    Datum::Timestamp(stamp) => Ok(render_temporal(&stamp_part(stamp), fmt)),
    Datum::Date(day_cnt) => Ok(render_temporal(&stamp_part(date_stamp(day_cnt)?), fmt)),
    Datum::Time(micro) => Ok(render_temporal(&time_part(micro, 0), fmt)),
    Datum::TimeTz(micro, offset) => Ok(render_temporal(&time_part(micro, offset), fmt)),
    other if is_numeric(other) => Ok(render_numeric_value(to_numeric(other)?.as_ref(), fmt)),
    other => datum_to_text(other).ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "formattable",
      actual: type_name(other),
    }))),
  }
}
