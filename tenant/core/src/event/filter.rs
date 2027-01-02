//! Strongly typed trigger source filters eliminating unescaped `#`, `:`, and `s3k/` splitting.

use anydb_rel_sys::normalize_tls_host;
use anydb_spi_tenant::match_event_pattern;
use anydb_spi_type::{EngineId, TenantId};
use byte_hex::{append_hex, hex_digit};

use crate::error::{Error, Result};

const MAX_S3_BUCKET_LEN: usize = 63;

/// Canonical trigger source predicate parsed from [`anydb_rel_sys::TriggerRuleRecord::source_prefix`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceFilter {
  /// Literal S3 key prefix/suffix predicate (`s3k/<bucket>/<prefix_hex>:<suffix_hex>#<kind>`).
  S3Literal {
    /// Target bucket name (never empty; contains no `/`, `#`, `:`, `*`, or control bytes).
    bucket: String,
    /// Decoded raw byte prefix matched against the un-trimmed S3 object key.
    prefix: Vec<u8>,
    /// Decoded raw byte suffix matched against the un-trimmed S3 object key.
    suffix: Vec<u8>,
    /// Optional case-insensitive event kind (`None` matches any kind `*`).
    event_kind: Option<String>,
  },
  /// Control-plane certificate lifecycle predicate (`sys/cert/<domain>[#<kind>]`).
  SysCert {
    /// Normalized TLS host or root-only `"*"` wildcard.
    domain: String,
    /// Optional case-insensitive event kind (`None` matches any kind).
    event_kind: Option<String>,
  },
  /// General `<path>[#<event>]` predicate evaluated by [`match_event_pattern`].
  Pattern {
    /// Original pattern text forwarded to [`match_event_pattern`].
    raw: String,
    /// Path component before `#`.
    path_pat: String,
    /// Optional event kind component after `#`.
    kind_pat: Option<String>,
  },
}

fn is_valid_s3_bucket_label(bucket: &str) -> bool {
  !bucket.is_empty()
    && bucket.len() <= MAX_S3_BUCKET_LEN
    && !matches!(bucket, "." | "..")
    && bucket
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn is_valid_kind_token(kind: &str) -> bool {
  !kind.is_empty()
    && !kind.contains('#')
    && !kind.contains('/')
    && (kind == "*" || !kind.contains('*'))
    && !kind
      .bytes()
      .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
  let raw = hex.as_bytes();
  if raw.len() % 2 != 0 {
    return Err(Error::InvalidRow("odd hex length in s3k trigger filter"));
  }
  let mut out = Vec::with_capacity(raw.len() / 2);
  let (pairs, _) = raw.as_chunks::<2>();
  for &[hi_b, lo_b] in pairs {
    let (Some(hi), Some(lo)) = (hex_digit(hi_b), hex_digit(lo_b)) else {
      return Err(Error::InvalidRow("invalid hex digit in s3k trigger filter"));
    };
    out.push((hi << 4) | lo);
  }
  Ok(out)
}

impl SourceFilter {
  /// Strictly parses a literal `s3k/<bucket>/<prefix_hex>:<suffix_hex>#<kind>` rule predicate.
  ///
  /// Enforces bucket, hex-pair, and event-kind invariants locally because
  /// `rel/engine/sys/src/validate.rs` short-circuits `s3k/` checks.
  pub fn parse_s3_literal(raw: &str) -> Result<Self> {
    let rest = raw
      .strip_prefix("s3k/")
      .ok_or(Error::InvalidRow("missing s3k/ prefix"))?;
    let (bucket, filter_and_kind) = rest
      .split_once('/')
      .ok_or(Error::InvalidRow("missing bucket separator in s3k filter"))?;
    if !is_valid_s3_bucket_label(bucket) {
      return Err(Error::InvalidRow("invalid bucket name in s3k filter"));
    }
    let (filter_hex, kind_pat) = filter_and_kind
      .split_once('#')
      .ok_or(Error::InvalidRow("missing event kind in s3k filter"))?;
    if !is_valid_kind_token(kind_pat) {
      return Err(Error::InvalidRow("invalid event kind in s3k filter"));
    }
    let (prefix_hex, suffix_hex) = filter_hex
      .split_once(':')
      .ok_or(Error::InvalidRow("missing hex colon in s3k filter"))?;
    let prefix = decode_hex_bytes(prefix_hex)?;
    let suffix = decode_hex_bytes(suffix_hex)?;
    let event_kind = if kind_pat == "*" {
      None
    } else {
      Some(kind_pat.to_owned())
    };
    Ok(Self::S3Literal {
      bucket: bucket.to_owned(),
      prefix,
      suffix,
      event_kind,
    })
  }

  /// Parses and normalizes a rule `source_pattern` for `owner`.
  pub fn parse_for_owner(owner: TenantId, raw: &str) -> Result<Self> {
    if raw.starts_with("s3k/") {
      return Self::parse_s3_literal(raw);
    }
    let (path_part, kind_part) = match raw.split_once('#') {
      Some((path, kind)) => (path, Some(kind)),
      None => (raw, None),
    };
    if let Some(domain_raw) = path_part.strip_prefix("sys/cert/") {
      if let Some(kind) = kind_part
        && !is_valid_kind_token(kind)
      {
        return Err(Error::InvalidRow("invalid event kind in sys/cert pattern"));
      }
      let domain = if owner == TenantId::ROOT && domain_raw == "*" {
        String::from("*")
      } else {
        if domain_raw.contains('/') {
          return Err(Error::InvalidRow("invalid sys/cert source_pattern"));
        }
        normalize_tls_host(domain_raw).ok_or(Error::InvalidRow("invalid sys/cert domain"))?
      };
      return Ok(Self::SysCert {
        domain,
        event_kind: kind_part.filter(|k| *k != "*").map(str::to_owned),
      });
    }
    Ok(Self::Pattern {
      raw: raw.to_owned(),
      path_pat: path_part.to_owned(),
      kind_pat: kind_part.map(str::to_owned),
    })
  }

  /// Parses a persisted `TriggerRuleRecord::source_prefix` into a typed filter.
  pub fn parse_persisted(raw: &str) -> Result<Self> {
    if raw.starts_with("s3k/") {
      return Self::parse_s3_literal(raw);
    }
    let (path_part, kind_part) = match raw.split_once('#') {
      Some((path, kind)) => (path, Some(kind)),
      None => (raw, None),
    };
    if let Some(domain_raw) = path_part.strip_prefix("sys/cert/")
      && !domain_raw.is_empty()
      && !domain_raw.contains('/')
    {
      if let Some(kind) = kind_part
        && !is_valid_kind_token(kind)
      {
        return Err(Error::InvalidRow("invalid event kind in sys/cert pattern"));
      }
      return Ok(Self::SysCert {
        domain: domain_raw.to_owned(),
        event_kind: kind_part.filter(|k| *k != "*").map(str::to_owned),
      });
    }
    Ok(Self::Pattern {
      raw: raw.to_owned(),
      path_pat: path_part.to_owned(),
      kind_pat: kind_part.map(str::to_owned),
    })
  }

  /// Formats this filter back into its canonical persisted `source_prefix` representation.
  #[must_use]
  pub fn to_canonical_string(&self) -> String {
    match self {
      Self::S3Literal {
        bucket,
        prefix,
        suffix,
        event_kind,
      } => {
        let kind_len = event_kind.as_deref().map_or(1, str::len);
        let mut out =
          String::with_capacity(6 + bucket.len() + prefix.len() * 2 + suffix.len() * 2 + kind_len);
        out.push_str("s3k/");
        out.push_str(bucket);
        out.push('/');
        append_hex(prefix, &mut out);
        out.push(':');
        append_hex(suffix, &mut out);
        out.push('#');
        if let Some(kind) = event_kind.as_deref() {
          out.push_str(kind);
        } else {
          out.push('*');
        }
        out
      }
      Self::SysCert { domain, event_kind } => match event_kind {
        Some(kind) => format!("sys/cert/{domain}#{kind}"),
        None => format!("sys/cert/{domain}"),
      },
      Self::Pattern { raw, .. } => raw.clone(),
    }
  }

  /// Evaluates this filter against an incoming `(engine_id, source_path, event_kind)`.
  #[must_use]
  pub fn matches(&self, engine_id: EngineId, source_path: &str, event_kind: &str) -> bool {
    match self {
      Self::S3Literal {
        bucket,
        prefix,
        suffix,
        event_kind: kind_pat,
      } => {
        if engine_id != EngineId::S3 {
          return false;
        }
        if let Some(kind) = kind_pat
          && !kind.eq_ignore_ascii_case(event_kind)
        {
          return false;
        }
        let Some(after_s3) = source_path.strip_prefix("s3/") else {
          return false;
        };
        let Some((actual_bucket, object_key)) = after_s3.split_once('/') else {
          return false;
        };
        if actual_bucket != bucket {
          return false;
        }
        let obj_bytes = object_key.as_bytes();
        obj_bytes.starts_with(prefix) && obj_bytes.ends_with(suffix)
      }
      Self::SysCert {
        domain,
        event_kind: kind_pat,
      } => {
        if let Some(kind) = kind_pat
          && !kind.eq_ignore_ascii_case(event_kind)
        {
          return false;
        }
        let Some(actual_domain) = source_path.strip_prefix("sys/cert/") else {
          return false;
        };
        if domain == "*" {
          !actual_domain.is_empty() && !actual_domain.contains('/')
        } else {
          actual_domain == domain
        }
      }
      Self::Pattern { raw, .. } => match_event_pattern(raw, source_path, event_kind),
    }
  }

  /// Projects a filter into `(source_path, event_kind)` for DLQ replay without ad-hoc `#` splitting.
  #[must_use]
  pub fn replay_target(&self) -> (String, String) {
    match self {
      Self::S3Literal {
        bucket,
        prefix,
        event_kind,
        ..
      } => {
        let prefix_str = String::from_utf8_lossy(prefix);
        let kind = match event_kind.as_deref() {
          Some(k) => k.to_owned(),
          None => String::from("replay"),
        };
        (format!("s3/{bucket}/{prefix_str}"), kind)
      }
      Self::SysCert { domain, event_kind } => {
        let kind = match event_kind.as_deref() {
          Some(k) => k.to_owned(),
          None => String::from("replay"),
        };
        (format!("sys/cert/{domain}"), kind)
      }
      Self::Pattern {
        path_pat, kind_pat, ..
      } => {
        let source_path = path_pat.trim_end_matches('*').to_owned();
        let kind = match kind_pat.as_deref().filter(|k| !k.is_empty() && *k != "*") {
          Some(k) => k.to_owned(),
          None => String::from("replay"),
        };
        (source_path, kind)
      }
    }
  }
}
