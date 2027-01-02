//! CSV record decoding helper for [`TextCopyDecoder`].

use crate::{
  error::{Error, Result},
  text::{FieldSink, TextCopyDecoder},
};

impl TextCopyDecoder {
  pub(crate) fn decode_csv_with<'a, S: FieldSink<'a>>(
    &self,
    line: &'a [u8],
    sink: &mut S,
  ) -> Result<()> {
    let delimiter = self.delimiter;
    let quote = self.quote;
    let escape = self.escape;
    let mut pos = 0_usize;
    let mut col_idx = 0_usize;
    loop {
      let mut mark = sink.begin_field(pos);
      let mut is_empty = true;
      let mut was_quoted = false;
      let mut quoted = false;
      let mut after_quote = false;
      let mut quote_inner_end = pos;
      let mut hit_delim = false;
      loop {
        let Some(&byte) = line.get(pos) else {
          if quoted {
            sink.clear_row();
            return Err(Error::UnterminatedQuote);
          }
          break;
        };
        pos = pos.saturating_add(1);
        if quoted {
          if byte == escape && escape != quote {
            match line.get(pos).copied() {
              Some(next) if next == quote || next == escape => {
                let buf = sink.materialize_buf(mark, line, pos - 1);
                pos = pos.saturating_add(1);
                buf.push(next);
              }
              _ => sink.push_byte(byte),
            }
          } else if byte == quote {
            if escape == quote && line.get(pos) == Some(&quote) {
              let buf = sink.materialize_buf(mark, line, pos - 1);
              pos = pos.saturating_add(1);
              buf.push(quote);
            } else {
              quoted = false;
              after_quote = true;
              quote_inner_end = pos - 1;
            }
          } else {
            sink.push_byte(byte);
          }
          continue;
        }
        if after_quote {
          if byte == delimiter {
            hit_delim = true;
            break;
          }
          // Allow only a single trailing `\r` from a `\r\n` line terminator.
          if byte == b'\r' && pos == line.len() {
            continue;
          }
          sink.clear_row();
          return Err(Error::DataAfterClosingQuote);
        }
        if byte == quote {
          if is_empty && !was_quoted {
            quoted = true;
            was_quoted = true;
            sink.skip_leading(&mut mark, pos);
            continue;
          }
          sink.clear_row();
          return Err(Error::UnescapedQuote);
        }
        if byte == delimiter {
          quote_inner_end = pos - 1;
          hit_delim = true;
          break;
        }
        // Only strip a single trailing `\r` belonging to `\r\n` at the very end of the line.
        if byte == b'\r' && pos == line.len() {
          if is_empty {
            sink.skip_leading(&mut mark, pos);
          } else {
            let _ = sink.materialize_buf(mark, line, pos - 1);
          }
          continue;
        }
        is_empty = false;
        sink.push_byte(byte);
      }
      if !hit_delim && !was_quoted {
        quote_inner_end = pos;
      }
      let field_bytes = sink.field_bytes(mark, line, quote_inner_end);
      if self.is_csv_null(field_bytes, was_quoted, col_idx) {
        sink.finish_null(mark);
      } else {
        sink.finish_value(mark, line, quote_inner_end);
      }
      if !hit_delim {
        break;
      }
      col_idx = col_idx.saturating_add(1);
    }
    Ok(())
  }

  fn is_csv_null(&self, field: &[u8], was_quoted: bool, col_idx: usize) -> bool {
    if field != self.null_bytes.as_slice() {
      return false;
    }
    if was_quoted {
      contains_col(&self.force_null_col_li, col_idx)
    } else {
      !contains_col(&self.force_not_null_col_li, col_idx)
    }
  }
}

fn contains_col(sorted_cols: &[u32], col_idx: usize) -> bool {
  u32::try_from(col_idx)
    .ok()
    .is_some_and(|idx| sorted_cols.binary_search(&idx).is_ok())
}
