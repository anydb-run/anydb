//! Zero-regex RFC 8601 `Authentication-Results` formatting and `pvalue` escaping.

use std::fmt::Write as _;

/// Authentication method identifier in an RFC 8601 `Authentication-Results` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthResMethod {
  Spf,
  Dkim,
  Dmarc,
  Arc,
}

impl AuthResMethod {
  /// Returns the canonical lowercase RFC 8601 method token.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Spf => "spf",
      Self::Dkim => "dkim",
      Self::Dmarc => "dmarc",
      Self::Arc => "arc",
    }
  }
}

/// Evaluation result keyword in an RFC 8601 `Authentication-Results` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthResStatus {
  Pass,
  Fail,
  SoftFail,
  Neutral,
  None,
  TempError,
  PermError,
  Policy,
  BestGuessPass,
}

impl AuthResStatus {
  /// Returns the canonical lowercase RFC 8601 result token.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Pass => "pass",
      Self::Fail => "fail",
      Self::SoftFail => "softfail",
      Self::Neutral => "neutral",
      Self::None => "none",
      Self::TempError => "temperror",
      Self::PermError => "permerror",
      Self::Policy => "policy",
      Self::BestGuessPass => "bestguesspass",
    }
  }
}

/// Property-value pair (`ptype.property=pvalue`) attached to an authentication entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthResProp {
  pub ptype: &'static str,
  pub property: &'static str,
  pub value: String,
}

impl AuthResProp {
  /// Creates a new property tuple (`ptype.property=value`).
  pub fn new(ptype: &'static str, property: &'static str, value: impl Into<String>) -> Self {
    Self {
      ptype,
      property,
      value: value.into(),
    }
  }
}

/// Single method evaluation clause inside `Authentication-Results`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthResEntry {
  pub method: AuthResMethod,
  pub result: AuthResStatus,
  pub reason: Option<String>,
  pub prop_li: Vec<AuthResProp>,
}

impl AuthResEntry {
  /// Builds an entry with method and status.
  pub fn new(method: AuthResMethod, result: AuthResStatus) -> Self {
    Self {
      method,
      result,
      reason: None,
      prop_li: Vec::new(),
    }
  }

  /// Attaches an optional human-readable `reason=` text.
  pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
    self.reason = Some(reason.into());
    self
  }

  /// Appends one `ptype.property=value` attribute.
  pub fn with_prop(
    mut self,
    ptype: &'static str,
    property: &'static str,
    value: impl Into<String>,
  ) -> Self {
    self.prop_li.push(AuthResProp::new(ptype, property, value));
    self
  }
}

/// Formats an RFC 8601 `pvalue`, wrapping in quotes and escaping `\` and `"` whenever
/// `val` is empty or contains whitespace, RFC 2045 `tspecials`, or control bytes.
/// Control characters (`\r`, `\n`, `\0`, etc.) are stripped to prevent header injection.
pub fn format_pvalue(val: &str) -> String {
  let clean: String = val
    .chars()
    .filter(|&c| !c.is_control() && c != '\r' && c != '\n')
    .collect();
  if !clean.is_empty() && !clean.bytes().any(needs_quoting) {
    return clean;
  }
  let mut out = String::with_capacity(clean.len() + 4);
  out.push('"');
  for ch in clean.chars() {
    if ch == '\\' || ch == '"' {
      out.push('\\');
    }
    out.push(ch);
  }
  out.push('"');
  out
}

#[inline]
fn needs_quoting(b: u8) -> bool {
  b <= b' '
    || b >= 0x7f
    || matches!(
      b,
      b'('
        | b')'
        | b'<'
        | b'>'
        | b'@'
        | b','
        | b';'
        | b':'
        | b'\\'
        | b'"'
        | b'/'
        | b'['
        | b']'
        | b'?'
        | b'='
    )
}

/// Sanitizes an identifier token (`authserv-id`, `ptype`, `property`) against CRLF injection.
fn sanitize_token(raw: &str) -> String {
  raw
    .chars()
    .filter(|&c| !c.is_control() && !c.is_whitespace() && c != ';')
    .collect()
}

/// Formats the value portion of RFC 8601 `Authentication-Results` (`<authserv-id>; ...`),
/// suitable for both `Authentication-Results:` and `ARC-Authentication-Results: i=N; ...`.
pub fn format_auth_results_value(authserv_id: &str, entry_li: &[AuthResEntry]) -> String {
  let serv = sanitize_token(authserv_id);
  let mut out = if serv.is_empty() {
    String::from("localhost")
  } else {
    serv
  };

  if entry_li.is_empty() {
    out.push_str("; none");
    return out;
  }

  for entry in entry_li {
    out.push_str(";\r\n\t");
    let _ = write!(out, "{}={}", entry.method.as_str(), entry.result.as_str());
    if let Some(reason) = &entry.reason {
      let _ = write!(out, " reason={}", format_pvalue(reason));
    }
    for prop in &entry.prop_li {
      let pt = sanitize_token(prop.ptype);
      let pn = sanitize_token(prop.property);
      if !pt.is_empty() && !pn.is_empty() {
        let _ = write!(out, " {pt}.{pn}={}", format_pvalue(&prop.value));
      }
    }
  }
  out
}

/// Formats a complete RFC 8601 `Authentication-Results: ...` header line (without trailing CRLF).
pub fn format_auth_results_header(authserv_id: &str, entry_li: &[AuthResEntry]) -> String {
  format!(
    "Authentication-Results: {}",
    format_auth_results_value(authserv_id, entry_li)
  )
}
