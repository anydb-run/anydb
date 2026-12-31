//! Lightweight JSON object writer for `mail.*` control-plane replies.

use core::fmt::Display;

use jsonb_doc::write_escaped_json_str;

/// Builds a flat JSON object while escaping string fields through `jsonb_doc`.
pub(crate) struct JsonObjWriter {
  out: String,
  first: bool,
}

impl Default for JsonObjWriter {
  fn default() -> Self {
    Self::new()
  }
}

impl JsonObjWriter {
  /// Creates an empty object writer.
  pub(crate) fn new() -> Self {
    Self {
      out: String::new(),
      first: true,
    }
  }

  fn begin_field(&mut self, key: &str) {
    if self.first {
      self.first = false;
      self.out.push('{');
    } else {
      self.out.push(',');
    }
    write_escaped_json_str(key, &mut self.out);
    self.out.push(':');
  }

  /// Appends a string field escaped as a JSON string literal.
  pub(crate) fn field_str(&mut self, key: &str, value: &str) -> &mut Self {
    self.begin_field(key);
    write_escaped_json_str(value, &mut self.out);
    self
  }

  /// Appends a numeric field rendered with `Display`.
  pub(crate) fn field_num(&mut self, key: &str, value: impl Display) -> &mut Self {
    self.begin_field(key);
    self.out.push_str(&value.to_string());
    self
  }

  /// Appends a boolean field.
  pub(crate) fn field_bool(&mut self, key: &str, value: bool) -> &mut Self {
    self.begin_field(key);
    self.out.push_str(if value { "true" } else { "false" });
    self
  }

  /// Appends a pre-rendered JSON value field.
  pub(crate) fn field_raw(&mut self, key: &str, raw_json: &str) -> &mut Self {
    self.begin_field(key);
    self.out.push_str(raw_json);
    self
  }

  /// Closes the object and returns the rendered JSON text.
  pub(crate) fn finish(mut self) -> String {
    if self.first {
      self.out.push('{');
    }
    self.out.push('}');
    self.out
  }
}
