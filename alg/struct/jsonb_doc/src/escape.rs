//! JSON string escaping shared by text rendering and external JSON writers.

use byte_hex::hex_pair;

pub(crate) trait JsonSink {
  fn push_ascii(&mut self, byte: u8);
  fn push_str_slice(&mut self, text: &str);

  /// Appends ASCII bytes such as a JSON number token or an escape sequence.
  fn push_ascii_bytes(&mut self, bytes: &[u8]) {
    for &byte in bytes {
      self.push_ascii(byte);
    }
  }
}

impl JsonSink for Vec<u8> {
  #[inline]
  fn push_ascii(&mut self, byte: u8) {
    self.push(byte);
  }

  #[inline]
  fn push_str_slice(&mut self, text: &str) {
    self.extend_from_slice(text.as_bytes());
  }

  #[inline]
  fn push_ascii_bytes(&mut self, bytes: &[u8]) {
    self.extend_from_slice(bytes);
  }
}

impl JsonSink for String {
  #[inline]
  fn push_ascii(&mut self, byte: u8) {
    self.push(char::from(byte));
  }

  #[inline]
  fn push_str_slice(&mut self, text: &str) {
    self.push_str(text);
  }

  #[inline]
  fn push_ascii_bytes(&mut self, bytes: &[u8]) {
    // Callers only pass validated ASCII JSON number tokens.
    for &byte in bytes {
      self.push(char::from(byte));
    }
  }
}

/// Appends `text` as a quoted RFC 8259 JSON string literal into `out`.
pub fn write_escaped_json_str(text: &str, out: &mut String) {
  write_escaped_json_sink(text, out);
}

/// Appends `text` as a quoted RFC 8259 JSON string literal into byte buffer `out`.
pub fn write_escaped_json_bytes(text: &str, out: &mut Vec<u8>) {
  write_escaped_json_sink(text, out);
}

pub(crate) fn write_escaped_json_sink(text: &str, out: &mut impl JsonSink) {
  out.push_ascii(b'"');
  let mut start = 0_usize;
  for (idx, &byte) in text.as_bytes().iter().enumerate() {
    let esc = match byte {
      b'"' => Some("\\\""),
      b'\\' => Some("\\\\"),
      b'\x08' => Some("\\b"),
      b'\x0c' => Some("\\f"),
      b'\n' => Some("\\n"),
      b'\r' => Some("\\r"),
      b'\t' => Some("\\t"),
      ch if ch < 0x20 => None,
      _ => continue,
    };
    if idx > start {
      out.push_str_slice(&text[start..idx]);
    }
    if let Some(esc) = esc {
      out.push_str_slice(esc);
    } else {
      let [hi, lo] = hex_pair(byte);
      out.push_str_slice("\\u00");
      out.push_ascii(hi);
      out.push_ascii(lo);
    }
    start = idx + 1;
  }
  if start < text.len() {
    out.push_str_slice(&text[start..]);
  }
  out.push_ascii(b'"');
}
