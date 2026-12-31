//! Header parsing, DMARC From alignment, signature capping, and DNS key query planning (`RV38_04`, `RV58_03`).

use std::{borrow::Cow, net::IpAddr};

use ihash::{HashSet as IHashSet, HashSetExt as _};
use smtp_codec::split_mailbox_norm;

use crate::{
  authcheck::MAX_DKIM_SIG_EVALS,
  util::{HeaderSlice, header_value_str, split_header_lines},
};

pub(crate) enum FromHeaderEval {
  Single(String),
  AmbiguousOrMalformed,
  Missing,
}

pub(crate) struct KeyQueryPlan {
  pub(crate) dkim_queries: Vec<(String, String)>,
  pub(crate) dkim_truncated: bool,
  pub(crate) arc_queries: Vec<(String, String)>,
  pub(crate) arc_truncated: bool,
}

pub(crate) fn normalize_key_part(raw: &str) -> String {
  raw.trim().trim_end_matches('.').to_ascii_lowercase()
}

pub(crate) fn normalize_dns_domain(raw: &str) -> Option<String> {
  let trimmed = raw.trim();
  if trimmed.starts_with('[') || trimmed.ends_with(']') {
    return None;
  }
  let clean = trimmed.trim_end_matches('.');
  if clean.is_empty() || !clean.contains('.') || clean.parse::<IpAddr>().is_ok() {
    return None;
  }
  anydb_mail_core::normalize_domain(clean).ok()
}

pub(crate) fn extract_domain_from_addr(addr: &str) -> Option<String> {
  let clean = addr.trim().trim_start_matches('<').trim_end_matches('>');
  let (_, domain) = clean.rsplit_once('@')?;
  anydb_mail_core::normalize_domain(domain).ok()
}

pub(crate) fn evaluate_header_from_domain(hdrs: &[HeaderSlice<'_>]) -> FromHeaderEval {
  let mut found_domain: Option<String> = None;
  let mut saw_from_header = false;
  for hdr in hdrs {
    if !hdr.name.eq_ignore_ascii_case(b"from") {
      continue;
    }
    saw_from_header = true;
    let Some(val) = header_value_str(hdr) else {
      return FromHeaderEval::AmbiguousOrMalformed;
    };
    let Some(addrs) = parse_mailbox_addresses(val) else {
      return FromHeaderEval::AmbiguousOrMalformed;
    };
    if addrs.len() != 1 {
      return FromHeaderEval::AmbiguousOrMalformed;
    }
    let Some(dom) = extract_domain_from_addr(&addrs[0]) else {
      return FromHeaderEval::AmbiguousOrMalformed;
    };
    if found_domain.is_some() {
      // Multiple RFC 5322 `From:` headers violate RFC 5322 section 3.6 / RFC 7489 DMARC syntax.
      return FromHeaderEval::AmbiguousOrMalformed;
    }
    found_domain = Some(dom);
  }
  match found_domain {
    Some(dom) => FromHeaderEval::Single(dom),
    None if saw_from_header => FromHeaderEval::AmbiguousOrMalformed,
    None => FromHeaderEval::Missing,
  }
}

pub(crate) fn cap_dkim_signatures<'a>(
  raw_msg: &'a [u8],
  hdrs: &[HeaderSlice<'a>],
  sep_offset: usize,
) -> (Cow<'a, [u8]>, bool) {
  let mut dkim_cnt = 0usize;
  for hdr in hdrs {
    if hdr.name.eq_ignore_ascii_case(b"dkim-signature") {
      dkim_cnt += 1;
      if dkim_cnt > MAX_DKIM_SIG_EVALS {
        let mut out = Vec::with_capacity(raw_msg.len());
        let mut kept_dkim = 0usize;
        for h in hdrs {
          if h.name.eq_ignore_ascii_case(b"dkim-signature") {
            kept_dkim += 1;
            if kept_dkim > MAX_DKIM_SIG_EVALS {
              continue;
            }
          }
          out.extend_from_slice(h.raw_with_eol);
        }
        if sep_offset < raw_msg.len() {
          out.extend_from_slice(&raw_msg[sep_offset..]);
        }
        return (Cow::Owned(out), true);
      }
    }
  }
  (Cow::Borrowed(raw_msg), false)
}

fn strip_ascii_ws(raw: &str) -> String {
  if !raw.bytes().any(|b| b.is_ascii_whitespace()) {
    return raw.to_owned();
  }
  let mut out = String::with_capacity(raw.len());
  for &b in raw.as_bytes() {
    if !b.is_ascii_whitespace() {
      out.push(char::from(b));
    }
  }
  out
}

fn extract_dkim_tag_pair(val_str: &str) -> Option<(String, String)> {
  let mut d_tag: Option<String> = None;
  let mut s_tag: Option<String> = None;
  for part in val_str.split(';') {
    let Some((k, v)) = part.split_once('=') else {
      continue;
    };
    let k_trim = k.trim();
    if k_trim.eq_ignore_ascii_case("d") {
      let cleaned = strip_ascii_ws(v);
      if !cleaned.is_empty() {
        d_tag = Some(normalize_key_part(&cleaned));
      }
    } else if k_trim.eq_ignore_ascii_case("s") {
      let cleaned = strip_ascii_ws(v);
      if !cleaned.is_empty() {
        s_tag = Some(normalize_key_part(&cleaned));
      }
    }
  }
  match (d_tag, s_tag) {
    (Some(d), Some(s)) => Some((d, s)),
    _ => None,
  }
}

pub(crate) fn collect_dkim_and_arc_key_queries(
  hdrs: &[HeaderSlice<'_>],
  dkim_limit: usize,
  arc_limit: usize,
) -> KeyQueryPlan {
  let mut dkim_seen: IHashSet<(String, String)> = IHashSet::new();
  let mut dkim_queries = Vec::new();
  let mut dkim_truncated = false;
  let mut dkim_hdr_cnt = 0usize;

  let mut arc_seen: IHashSet<(String, String)> = IHashSet::new();
  let mut arc_queries = Vec::new();
  let mut arc_truncated = false;

  for hdr in hdrs {
    let is_dkim = hdr.name.eq_ignore_ascii_case(b"dkim-signature");
    let is_arc = !is_dkim
      && (hdr.name.eq_ignore_ascii_case(b"arc-message-signature")
        || hdr.name.eq_ignore_ascii_case(b"arc-seal"));
    if !is_dkim && !is_arc {
      continue;
    }

    if is_dkim {
      dkim_hdr_cnt += 1;
      if dkim_hdr_cnt > MAX_DKIM_SIG_EVALS || dkim_queries.len() >= dkim_limit {
        dkim_truncated = true;
        if arc_truncated || arc_queries.len() >= arc_limit {
          break;
        }
        continue;
      }
    } else if arc_queries.len() >= arc_limit {
      arc_truncated = true;
      if dkim_truncated || dkim_queries.len() >= dkim_limit {
        break;
      }
      continue;
    }

    let Some(val_str) = header_value_str(hdr) else {
      continue;
    };
    let Some((d, s)) = extract_dkim_tag_pair(val_str) else {
      continue;
    };

    if is_dkim {
      if !dkim_seen.contains(&(d.clone(), s.clone())) {
        if dkim_queries.len() >= dkim_limit {
          dkim_truncated = true;
          if arc_truncated || arc_queries.len() >= arc_limit {
            break;
          }
          continue;
        }
        dkim_seen.insert((d.clone(), s.clone()));
        dkim_queries.push((d, s));
      }
    } else if !arc_seen.contains(&(d.clone(), s.clone())) {
      if arc_queries.len() >= arc_limit {
        arc_truncated = true;
        if dkim_truncated || dkim_queries.len() >= dkim_limit {
          break;
        }
        continue;
      }
      arc_seen.insert((d.clone(), s.clone()));
      arc_queries.push((d, s));
    }

    if dkim_truncated && arc_truncated {
      break;
    }
  }

  KeyQueryPlan {
    dkim_queries,
    dkim_truncated,
    arc_queries,
    arc_truncated,
  }
}

/// Extracts normalized `local@domain` email addresses from an RFC 5322 address header value.
///
/// Fails closed (returns an empty vector) when any comma-separated segment is empty or
/// malformed, quotes/brackets are unbalanced, or multiple `<...>` pairs appear in one segment.
pub(crate) fn extract_mailbox_addresses(val: &str) -> Vec<String> {
  parse_mailbox_addresses(val).unwrap_or_default()
}

pub(crate) fn parse_mailbox_addresses(val: &str) -> Option<Vec<String>> {
  if val
    .bytes()
    .any(|b| (b < 0x20 && !matches!(b, b'\t' | b'\r' | b'\n')) || b == 0x7f)
  {
    return None;
  }
  let mut out = Vec::new();
  let mut in_quote = false;
  let mut escape = false;
  let mut start = 0usize;
  let mut parts = Vec::new();
  for (idx, ch) in val.char_indices() {
    if escape {
      escape = false;
      continue;
    }
    if ch == '\\' && in_quote {
      escape = true;
      continue;
    }
    if ch == '"' {
      in_quote = !in_quote;
      continue;
    }
    if ch == ',' && !in_quote {
      parts.push(&val[start..idx]);
      start = idx + 1;
    }
  }
  if in_quote || escape {
    return None;
  }
  parts.push(&val[start..]);

  for raw in parts {
    out.push(parse_single_mailbox(raw)?);
  }
  if out.is_empty() {
    return None;
  }
  Some(out)
}

fn parse_single_mailbox(raw: &str) -> Option<String> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return None;
  }
  let mut in_quote = false;
  let mut escape = false;
  let mut lt_pos: Option<usize> = None;
  let mut gt_pos: Option<usize> = None;
  for (idx, ch) in trimmed.char_indices() {
    if escape {
      escape = false;
      continue;
    }
    if ch == '\\' && in_quote {
      escape = true;
      continue;
    }
    if ch == '"' {
      in_quote = !in_quote;
      continue;
    }
    if in_quote {
      continue;
    }
    if ch == '<' {
      if lt_pos.is_some() || gt_pos.is_some() {
        return None;
      }
      lt_pos = Some(idx);
    } else if ch == '>' {
      if lt_pos.is_none() || gt_pos.is_some() {
        return None;
      }
      gt_pos = Some(idx);
    }
  }
  if in_quote || escape {
    return None;
  }
  let addr_candidate = match (lt_pos, gt_pos) {
    (Some(lt), Some(gt)) => {
      let prefix = trimmed[..lt].trim();
      let suffix = trimmed[gt + 1..].trim();
      if !suffix.is_empty() || !is_valid_display_prefix(prefix) {
        return None;
      }
      trimmed[lt + 1..gt].trim()
    }
    (None, None) => trimmed,
    _ => return None,
  };
  let (local, dom) = split_mailbox_norm(addr_candidate)?;
  Some(format!("{local}@{dom}"))
}

fn is_valid_display_prefix(prefix: &str) -> bool {
  let mut in_quote = false;
  let mut escape = false;
  let mut paren_depth = 0usize;
  for ch in prefix.chars() {
    if escape {
      escape = false;
      continue;
    }
    if ch == '\\' && in_quote {
      escape = true;
      continue;
    }
    if ch == '"' {
      in_quote = !in_quote;
      continue;
    }
    if in_quote {
      continue;
    }
    if ch == '(' {
      paren_depth += 1;
    } else if ch == ')' {
      if paren_depth == 0 {
        return false;
      }
      paren_depth -= 1;
    } else if matches!(ch, '@' | '<' | '>' | ',' | ';' | ':' | '[' | ']' | '\\') {
      return false;
    }
  }
  !in_quote && !escape && paren_depth == 0
}

/// Strips incoming `Authentication-Results` headers claiming our local `authserv_id`,
/// borrowing `raw_msg` with zero extra allocation/copy when no spoofed headers exist (`RV38_04`).
pub(crate) fn strip_forged_auth_results<'a>(raw_msg: &'a [u8], authserv_id: &str) -> Cow<'a, [u8]> {
  let target = authserv_id.trim();
  if target.is_empty() {
    return Cow::Borrowed(raw_msg);
  }
  let (hdrs, _, sep_offset) = split_header_lines(raw_msg);
  if hdrs.is_empty() {
    return Cow::Borrowed(raw_msg);
  }
  let has_forged = hdrs.iter().any(|hdr| is_forged_auth_header(hdr, target));
  if !has_forged {
    return Cow::Borrowed(raw_msg);
  }
  let mut out = Vec::with_capacity(raw_msg.len());
  for hdr in hdrs {
    if is_forged_auth_header(&hdr, target) {
      continue;
    }
    out.extend_from_slice(hdr.raw_with_eol);
  }
  if sep_offset < raw_msg.len() {
    out.extend_from_slice(&raw_msg[sep_offset..]);
  }
  Cow::Owned(out)
}

fn is_forged_auth_header(hdr: &HeaderSlice<'_>, target: &str) -> bool {
  if !hdr.name.eq_ignore_ascii_case(b"authentication-results") {
    return false;
  }
  let Some(val) = header_value_str(hdr) else {
    return false;
  };
  let token = val
    .trim_start()
    .split([';', ' ', '\t', '\r', '\n'])
    .next()
    .unwrap_or("");
  token.eq_ignore_ascii_case(target)
}
