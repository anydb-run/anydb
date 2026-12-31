use memchr::memchr2;

use crate::line::{STEP, is_list_dict, split_nt_line_li};

const SPACE_BUF: &str = "                                                                ";

/// Write an inline value back; when the translation contains newlines (`\n` / `\r\n` / `\r`) or a list item looks like `key: val`, switch to putting the label on its own line and indenting the body one level, with zero intermediate allocations throughout
pub fn render_inline(out: &mut String, indent: usize, tag: &str, text: &str) {
  push_indent(out, indent);
  out.push_str(tag);
  if memchr2(b'\n', b'\r', text.as_bytes()).is_none() && !(tag == "-" && is_list_dict(text)) {
    if !text.is_empty() {
      out.push(' ');
      out.push_str(text);
    }
    return;
  }
  out.push('\n');
  render_block(out, indent + STEP, text);
}

/// Write back a `>` multiline value (stream-normalize `\r\n` / `\r`, with zero temporary `String` allocations)
pub fn render_block(out: &mut String, indent: usize, text: &str) {
  for (i, line) in split_nt_line_li(text).enumerate() {
    if i > 0 {
      out.push('\n');
    }
    push_indent(out, indent);
    out.push('>');
    if !line.is_empty() {
      out.push(' ');
      out.push_str(line);
    }
  }
}

/// Copy space blocks in bulk instead of pushing character by character
#[inline]
pub fn push_indent(out: &mut String, mut indent: usize) {
  if indent == 0 {
    return;
  }
  while indent > SPACE_BUF.len() {
    out.push_str(SPACE_BUF);
    indent -= SPACE_BUF.len();
  }
  // SAFETY: the while loop has already ensured `indent <= SPACE_BUF.len()`, and SPACE_BUF is all spaces
  // (ASCII), so any prefix is a valid character boundary
  out.push_str(unsafe { SPACE_BUF.get_unchecked(..indent) });
}
