//! Session variable assignment, timeout resolution and text normalization.

use super::*;

/// Resolves the four-level timeout clamp of one identity.
pub(super) fn resolve_timeout(var: &SessionVar, identity: &SessionIdentity) -> EffectiveTimeout {
  let session = TimeoutCfg {
    statement_ms: var.max_execution_time_ms,
    ..TimeoutCfg::default()
  };
  EffectiveTimeout::resolve(
    session,
    identity.tenant_ceiling,
    identity.db_ceiling,
    identity.role_ceiling,
  )
}

/// Applies one `name = value` assignment.
pub(super) fn apply_assignment<B: KvClient>(
  session: &mut MariaDbSession<B>,
  name: String,
  value: &str,
) -> Result<()> {
  let raw = unquote(value);
  match name.as_str() {
    "max_execution_time" => {
      session.var.max_execution_time_ms = raw
        .parse::<u64>()
        .map_err(|_| Error::Protocol("invalid max_execution_time"))?;
      session.recompute_timeout();
    }
    "autocommit" => {
      session.var.autocommit = parse_bool(value).ok_or(Error::Protocol("invalid autocommit"))?;
    }
    "sql_mode" => {
      session.var.sql_mode = sql_mode_mask(raw);
    }
    "transaction_isolation" | "tx_isolation" => {
      if let Some(isolation) = IsolationKind::parse(raw) {
        session.var.isolation = isolation;
      }
    }
    "character_set_client" => {
      session.var.charset_client =
        charset_index(raw).ok_or(Error::Protocol("unknown character set"))?;
    }
    "character_set_connection" => {
      session.var.charset_connection =
        charset_index(raw).ok_or(Error::Protocol("unknown character set"))?;
    }
    "character_set_results" => {
      session.var.charset_results =
        charset_index(raw).ok_or(Error::Protocol("unknown character set"))?;
    }
    "collation_connection" => {
      session.var.collation_connection =
        collation_index(raw).ok_or(Error::Protocol("unknown collation"))?;
    }
    "collation_server" => {
      session.var.collation_server =
        collation_index(raw).ok_or(Error::Protocol("unknown collation"))?;
    }
    "time_zone" => {
      session.var.time_zone = TIME_ZONE_LI
        .iter()
        .position(|zone| zone.eq_ignore_ascii_case(raw))
        .map_or(0, |index| u8::try_from(index).unwrap_or(0));
    }
    "init_connect" => {
      session.var.init_connect = LocalHipStr::from(raw.to_owned());
    }
    "interactive_timeout" => {
      session.var.interactive_timeout = parse_u32(raw, "interactive_timeout")?;
    }
    "wait_timeout" => {
      session.var.wait_timeout = parse_u32(raw, "wait_timeout")?;
    }
    "net_write_timeout" => {
      session.var.net_write_timeout = parse_u32(raw, "net_write_timeout")?;
    }
    "net_read_timeout" => {
      session.var.net_read_timeout = parse_u32(raw, "net_read_timeout")?;
    }
    "max_allowed_packet" => {
      session.var.max_allowed_packet = parse_u32(raw, "max_allowed_packet")?;
    }
    "sql_auto_is_null" => {
      session.var.sql_auto_is_null =
        parse_bool(value).ok_or(Error::Protocol("invalid sql_auto_is_null"))?;
    }
    "lower_case_table_names" => {
      session.var.lower_case_table_names = raw
        .parse::<u8>()
        .map_err(|_| Error::Protocol("invalid lower_case_table_names"))?;
    }
    _ => {}
  }
  Ok(())
}

/// Parses one unsigned session counter.
pub(super) fn parse_u32(raw: &str, name: &'static str) -> Result<u32> {
  raw.parse::<u32>().map_err(|_| Error::Protocol(name))
}

/// Strips one leading keyword when it is followed by a boundary.
pub(super) fn strip_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
  let head = text.get(..word.len())?;
  if !head.eq_ignore_ascii_case(word) {
    return None;
  }
  let rest = &text[word.len()..];
  match rest.as_bytes().first() {
    None => Some(rest),
    Some(byte) if byte.is_ascii_whitespace() => Some(rest),
    _ => None,
  }
}

/// Whether `text` starts with `word` on a word boundary.
pub(super) fn starts_word(text: &str, word: &str) -> bool {
  strip_word(text, word).is_some()
}

/// Strips one optional `SET` scope modifier.
pub(super) fn strip_modifier(text: &str) -> Option<&str> {
  for word in ["SESSION", "LOCAL", "GLOBAL"] {
    if let Some(rest) = strip_word(text, word) {
      return Some(rest);
    }
  }
  None
}

/// Normalizes a `SET` target to a bare lowercase variable name.
pub(super) fn normalize_target(raw: &str) -> String {
  let mut text = raw.trim();
  if let Some(rest) = text.strip_prefix("@@") {
    text = rest;
  }
  for prefix in ["session.", "local.", "global."] {
    if let Some(rest) = strip_prefix_ascii(text, prefix) {
      text = rest;
      break;
    }
  }
  text
    .trim_matches(|ch| ch == '`' || ch == '"')
    .to_ascii_lowercase()
}

/// Case-insensitive prefix strip over ASCII bytes.
pub(super) fn strip_prefix_ascii<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
  let head = text.get(..prefix.len())?;
  head
    .eq_ignore_ascii_case(prefix)
    .then_some(&text[prefix.len()..])
}

/// Splits `text` on `sep` outside quotes and parentheses.
pub(super) fn split_top_level(text: &str, sep: u8) -> Vec<&str> {
  let mut part_li = Vec::new();
  let mut start = 0_usize;
  let mut quote: Option<u8> = None;
  let mut depth = 0_u32;
  let mut escaped = false;
  for (idx, byte) in text.bytes().enumerate() {
    if escaped {
      escaped = false;
      continue;
    }
    match quote {
      Some(_) if byte == b'\\' => escaped = true,
      Some(q) if byte == q => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'(' => depth = depth.saturating_add(1),
        b')' => depth = depth.saturating_sub(1),
        _ if byte == sep && depth == 0 => {
          part_li.push(text[start..idx].trim());
          start = idx + 1;
        }
        _ => {}
      },
    }
  }
  part_li.push(text[start..].trim());
  part_li
}

/// Splits one assignment at the first top-level `=` or `:=`.
pub(super) fn split_assign(part: &str) -> Option<(&str, &str)> {
  let raw = part.as_bytes();
  let mut quote: Option<u8> = None;
  let mut escaped = false;
  let mut idx = 0_usize;
  while idx < raw.len() {
    let byte = raw[idx];
    if escaped {
      escaped = false;
      idx += 1;
      continue;
    }
    match quote {
      Some(_) if byte == b'\\' => escaped = true,
      Some(q) if byte == q => quote = None,
      Some(_) => {}
      None => match byte {
        b'\'' | b'"' | b'`' => quote = Some(byte),
        b'=' => {
          let after = if raw.get(idx + 1) == Some(&b'=') {
            idx + 2
          } else {
            idx + 1
          };
          return Some((&part[..idx], &part[after..]));
        }
        b':' if raw.get(idx + 1) == Some(&b'=') => {
          return Some((&part[..idx], &part[idx + 2..]));
        }
        _ => {}
      },
    }
    idx += 1;
  }
  None
}

/// Validates one overlay index against its constant table.
pub(super) fn overlay_index(value: u8, len: usize, name: &'static str) -> Result<u8> {
  if usize::from(value) < len {
    Ok(value)
  } else {
    Err(Error::Protocol(name))
  }
}
