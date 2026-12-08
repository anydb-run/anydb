//! JSON reply projection, diagnostics and text formatting.

use anydb_base::{JsonbKind, JsonbValRef};

use crate::types::GetCfg;

/// Structured `JSON.RESP` value.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonResp {
  /// JSON null.
  Null,
  /// JSON boolean.
  Bool(bool),
  /// JSON number rendered as its canonical token.
  Number(String),
  /// JSON string.
  Text(String),
  /// JSON array.
  Array(Vec<JsonResp>),
  /// JSON object as ordered member pairs.
  Object(Vec<(String, JsonResp)>),
}

/// Canonical `JSON.TYPE` name of one value.
#[inline]
#[must_use]
pub(crate) fn type_name(val: JsonbValRef<'_>) -> &'static str {
  match val.kind() {
    JsonbKind::Object => "object",
    JsonbKind::Array => "array",
    JsonbKind::String => "string",
    JsonbKind::Number if val.is_integer() => "integer",
    JsonbKind::Number => "number",
    JsonbKind::Bool => "boolean",
    JsonbKind::Null => "null",
  }
}

/// Converts one borrowed value into its `JSON.RESP` projection.
pub(crate) fn resp_of(val: JsonbValRef<'_>) -> JsonResp {
  match val.kind() {
    JsonbKind::Object => {
      let Some(container) = val.as_container() else {
        return JsonResp::Object(Vec::new());
      };
      let len = container.object_len().unwrap_or(0);
      JsonResp::Object(
        (0..len)
          .filter_map(|idx| {
            container
              .object_pair(idx)
              .map(|(key, child)| (key.to_owned(), resp_of(child)))
          })
          .collect(),
      )
    }
    JsonbKind::Array => {
      let Some(container) = val.as_container() else {
        return JsonResp::Array(Vec::new());
      };
      let len = container.array_len().unwrap_or(0);
      JsonResp::Array(
        (0..len)
          .filter_map(|idx| container.get_index_usize(idx).map(resp_of))
          .collect(),
      )
    }
    JsonbKind::String => JsonResp::Text(val.as_str().unwrap_or_default().to_owned()),
    JsonbKind::Number => JsonResp::Number(json_text(val)),
    JsonbKind::Bool => JsonResp::Bool(val.as_bool().unwrap_or_default()),
    JsonbKind::Null => JsonResp::Null,
  }
}

/// Maximum nesting depth: scalars are `0`, every container adds one.
#[must_use]
pub(crate) fn depth_of(val: JsonbValRef<'_>) -> usize {
  let Some(container) = val.as_container() else {
    return 0;
  };
  let child_depth = if let Some(len) = container.array_len() {
    (0..len)
      .filter_map(|idx| container.get_index_usize(idx))
      .map(depth_of)
      .max()
      .unwrap_or(0)
  } else if let Some(len) = container.object_len() {
    (0..len)
      .filter_map(|idx| container.object_pair(idx))
      .map(|(_, child)| depth_of(child))
      .max()
      .unwrap_or(0)
  } else {
    0
  };
  child_depth + 1
}

/// Recursive field count: one per object member and array element.
#[must_use]
pub(crate) fn field_count(val: JsonbValRef<'_>) -> usize {
  let Some(container) = val.as_container() else {
    return 0;
  };
  if let Some(len) = container.array_len() {
    (0..len)
      .filter_map(|idx| container.get_index_usize(idx))
      .map(|child| 1 + field_count(child))
      .sum()
  } else if let Some(len) = container.object_len() {
    (0..len)
      .filter_map(|idx| container.object_pair(idx))
      .map(|(_, child)| 1 + field_count(child))
      .sum()
  } else {
    0
  }
}

/// Approximate memory footprint of one standalone value.
#[must_use]
pub(crate) fn memory_of(val: JsonbValRef<'_>) -> usize {
  let mut buf = Vec::new();
  val.write_root_bin(&mut buf);
  buf.len()
}

/// Canonical compact JSON text of one value.
#[must_use]
pub(crate) fn json_text(val: JsonbValRef<'_>) -> String {
  let mut buf = Vec::new();
  val.write_json(&mut buf);
  String::from_utf8(buf).unwrap_or_default()
}

/// Formats one value with the requested `JSON.GET` options.
#[must_use]
pub(crate) fn format_value(val: JsonbValRef<'_>, cfg: &GetCfg) -> String {
  let mut writer = Writer::new(cfg);
  writer.value(val);
  writer.into_string()
}

/// Text writer honoring indentation, newlines and spacing.
pub(crate) struct Writer<'a> {
  cfg: &'a GetCfg,
  out: Vec<u8>,
  depth: usize,
}

impl<'a> Writer<'a> {
  #[inline]
  pub(crate) fn new(cfg: &'a GetCfg) -> Self {
    Self {
      cfg,
      out: Vec::new(),
      depth: 0,
    }
  }

  #[inline]
  pub(crate) fn into_string(self) -> String {
    String::from_utf8(self.out).unwrap_or_default()
  }

  pub(crate) fn begin_object(&mut self) {
    self.out.push(b'{');
    self.depth += 1;
  }

  pub(crate) fn end_object(&mut self, empty: bool) {
    self.depth -= 1;
    if !empty {
      self.newline_indent();
    }
    self.out.push(b'}');
  }

  pub(crate) fn member_key(&mut self, key: &str) {
    self.string(key, false);
    self.out.push(b':');
    let space = self.cfg.space.as_deref().unwrap_or("");
    self.out.extend_from_slice(space.as_bytes());
  }

  /// Emits the separator and indentation before the next member.
  pub(crate) fn before_member(&mut self, first: &mut bool) {
    if *first {
      *first = false;
    } else {
      self.out.push(b',');
    }
    self.newline_indent();
  }

  pub(crate) fn value_li(&mut self, val_li: &[JsonbValRef<'_>]) {
    self.out.push(b'[');
    self.depth += 1;
    let mut first = true;
    for value in val_li {
      self.before_member(&mut first);
      self.value(*value);
    }
    self.depth -= 1;
    if !first {
      self.newline_indent();
    }
    self.out.push(b']');
  }

  pub(crate) fn value(&mut self, val: JsonbValRef<'_>) {
    match val.kind() {
      JsonbKind::Object => {
        let Some(container) = val.as_container() else {
          self.out.extend_from_slice(b"{}");
          return;
        };
        let len = container.object_len().unwrap_or(0);
        self.begin_object();
        let mut first = true;
        for idx in 0..len {
          let Some((key, child)) = container.object_pair(idx) else {
            continue;
          };
          self.before_member(&mut first);
          self.member_key(key);
          self.value(child);
        }
        self.end_object(first);
      }
      JsonbKind::Array => {
        let Some(container) = val.as_container() else {
          self.out.extend_from_slice(b"[]");
          return;
        };
        let len = container.array_len().unwrap_or(0);
        self.out.push(b'[');
        self.depth += 1;
        let mut first = true;
        for idx in 0..len {
          let Some(child) = container.get_index_usize(idx) else {
            continue;
          };
          self.before_member(&mut first);
          self.value(child);
        }
        self.depth -= 1;
        if !first {
          self.newline_indent();
        }
        self.out.push(b']');
      }
      JsonbKind::String => {
        let text = val.as_str().unwrap_or_default();
        self.string(text, self.cfg.noescape);
      }
      _ => val.write_json(&mut self.out),
    }
  }

  fn string(&mut self, text: &str, noescape: bool) {
    self.out.push(b'"');
    if noescape {
      self.out.extend_from_slice(text.as_bytes());
    } else {
      write_escaped(text, &mut self.out);
    }
    self.out.push(b'"');
  }

  fn newline_indent(&mut self) {
    let indent = self.cfg.indent.as_deref().unwrap_or("");
    let newline = match self.cfg.newline.as_deref() {
      Some(value) => value,
      None if self.cfg.indent.is_some() => "\n",
      None => "",
    };
    if newline.is_empty() && indent.is_empty() {
      return;
    }
    self.out.extend_from_slice(newline.as_bytes());
    for _ in 0..self.depth {
      self.out.extend_from_slice(indent.as_bytes());
    }
  }
}

fn write_escaped(text: &str, out: &mut Vec<u8>) {
  for ch in text.chars() {
    match ch {
      '"' => out.extend_from_slice(b"\\\""),
      '\\' => out.extend_from_slice(b"\\\\"),
      '\n' => out.extend_from_slice(b"\\n"),
      '\r' => out.extend_from_slice(b"\\r"),
      '\t' => out.extend_from_slice(b"\\t"),
      '\u{0008}' => out.extend_from_slice(b"\\b"),
      '\u{000C}' => out.extend_from_slice(b"\\f"),
      ch if ch < '\u{20}' => {
        let code = ch as u32;
        out.extend_from_slice(b"\\u00");
        out.extend_from_slice(format!("{code:02x}").as_bytes());
      }
      ch => {
        let mut buf = [0_u8; 4];
        out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
      }
    }
  }
}
