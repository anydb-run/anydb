//! Identifier normalization shared by the codec and the FDL generator.

/// Converts an upper-case acronym aware field name to snake_case.
///
/// Runs of capitals stay together (`HTTPServer` becomes `http_server`), and an
/// underscore already before a capital is kept without adding another one
/// (`user_ID` becomes `user_id`).
pub fn to_snake_case(name: &str) -> String {
  let byte_li = name.as_bytes();
  let mut out = String::with_capacity(name.len() + 4);
  for (index, ch) in name.char_indices() {
    if ch.is_ascii_uppercase() {
      if index > 0 {
        let prev = byte_li.get(index - 1).copied().unwrap_or(b'_');
        let next_lower = byte_li.get(index + 1).is_some_and(u8::is_ascii_lowercase);
        if prev != b'_' && (!prev.is_ascii_uppercase() || next_lower) {
          out.push('_');
        }
      }
      out.push(ch.to_ascii_lowercase());
    } else {
      out.push(ch);
    }
  }
  out
}
