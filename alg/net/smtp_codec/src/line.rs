//! Strict single-line CRLF and ASCII control-character validation helpers.

/// Returns `true` when `raw` contains CR, LF, NUL, or another ASCII control byte
/// (optionally permitting horizontal tab `\t` when `allow_tab` is `true`).
pub(crate) fn has_disallowed_ctl(raw: &str, allow_tab: bool) -> bool {
  raw.bytes().any(|b| {
    b == b'\r' || b == b'\n' || b == b'\0' || (b.is_ascii_control() && !(allow_tab && b == b'\t'))
  })
}

/// Strips one trailing `\r\n` (or accepts an unterminated single line when
/// `require_crlf` is `false`) while rejecting bare `\r`, bare `\n`, embedded line breaks,
/// NUL bytes, and unexpected ASCII control characters.
pub(crate) fn strip_strict_line(raw: &str, require_crlf: bool, allow_tab: bool) -> Option<&str> {
  let body = if let Some(stripped) = raw.strip_suffix("\r\n") {
    stripped
  } else if require_crlf || raw.ends_with('\n') || raw.ends_with('\r') {
    return None;
  } else {
    raw
  };
  if has_disallowed_ctl(body, allow_tab) {
    return None;
  }
  Some(body)
}
