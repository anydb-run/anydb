//! Real DNS-backed SPF, DKIM, DMARC, ARC and RFC 8601 Authentication-Results verification (`ML15`, `RV38_04`).

use core::{
  cell::Cell,
  future::Future,
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as StdResult,
};
use std::{borrow::Cow, net::SocketAddr};

use ihash::{HashMap as IHashMap, HashMapExt as _, HashSet as IHashSet, HashSetExt as _};
use mail_auth_core::{
  ArcChainStatus, AuthResEntry, AuthResMethod, AuthResStatus, DkimVerifyOpts, DmarcDnsAnswer,
  DmarcEval, DmarcEvalOutcome, DmarcPolicyAction, DmarcStep, SpfDnsAnswer, SpfEval, SpfOutcome,
  SpfQueryKind, SpfStep, format_auth_results_header, verify_arc, verify_dkim_all,
};

use crate::util::{HeaderSlice, header_value_str, split_header_lines, split_mailbox};

/// SPF pass flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_SPF_PASS: u16 = 1 << 0;
/// DKIM pass flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_DKIM_PASS: u16 = 1 << 1;
/// DMARC pass flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_DMARC_PASS: u16 = 1 << 2;
/// ARC valid chain flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_ARC_PASS: u16 = 1 << 3;

/// Hard upper bound on unique `(d=, s=)` DNS TXT lookups per inbound message (`RV38_04`).
pub const MAX_DKIM_KEY_QUERIES: usize = 10;
/// Hard upper bound on `DKIM-Signature` headers verified per inbound message (`RV38_04`).
pub const MAX_DKIM_SIG_EVALS: usize = 10;

/// Authentication inputs gathered from the SMTP session and DATA stream.
#[derive(Debug, Clone)]
pub struct InboundAuthInput<'a> {
  /// Client peer socket address.
  pub peer: SocketAddr,
  /// Client HELO/EHLO domain name.
  pub helo: &'a str,
  /// SMTP MAIL FROM address.
  pub sender: &'a str,
  /// Raw RFC 5322 message bytes with CRLF preserved.
  pub raw_eml: &'a [u8],
}

/// DNS lookup failure returned by [`AuthDnsSpi`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthDnsErr {
  /// Authoritative NXDOMAIN or empty RRset.
  NotFound,
  /// Transient resolver or upstream timeout/SERVFAIL.
  TempError,
}

/// Asynchronous DNS SPI used by [`DnsAuthVerifier`] to verify SPF, DKIM, DMARC and ARC.
pub trait AuthDnsSpi {
  /// Queries TXT records for `name`.
  fn lookup_txt(&self, name: &str) -> impl Future<Output = StdResult<Vec<String>, AuthDnsErr>>;

  /// Queries A records for `name`.
  fn lookup_a(&self, name: &str) -> impl Future<Output = StdResult<Vec<Ipv4Addr>, AuthDnsErr>>;

  /// Queries AAAA records for `name`.
  fn lookup_aaaa(&self, name: &str) -> impl Future<Output = StdResult<Vec<Ipv6Addr>, AuthDnsErr>>;

  /// Queries MX target host names for `name` ordered by preference.
  fn lookup_mx(&self, name: &str) -> impl Future<Output = StdResult<Vec<String>, AuthDnsErr>>;
}

/// Structured result of inbound authentication verification (`ML15`, `RV38_04`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthReport {
  /// Bitmask persisted into `MessageRecord.auth_result_mask`.
  pub mask: u16,
  /// Evaluated SPF outcome when run.
  pub spf_outcome: Option<SpfOutcome>,
  /// SPF domain authenticated by MAIL FROM or HELO fallback.
  pub spf_domain: Option<String>,
  /// Unique lowercase `d=` domains whose DKIM signature passed cryptographic verification.
  pub dkim_passed_domains: Vec<String>,
  /// DMARC evaluation outcome when run.
  pub dmarc_outcome: Option<DmarcEvalOutcome>,
  /// Effective DMARC policy disposition (`None`, `Quarantine`, or `Reject`).
  pub dmarc_action: DmarcPolicyAction,
  /// Whether DMARC evaluation encountered a transient DNS error.
  pub dmarc_temp_err: bool,
  /// Whether ARC key DNS resolution encountered a transient DNS error (`RV38_04`).
  pub arc_temp_err: bool,
  /// RFC 8617 ARC chain status.
  pub arc_status: ArcChainStatus,
  /// Structured RFC 8601 `Authentication-Results` entries.
  pub entries: Vec<AuthResEntry>,
}

impl AuthReport {
  /// Constructs an unverified baseline report (`mask = 0`, `p=none`).
  #[must_use]
  pub fn unverified() -> Self {
    Self {
      mask: 0,
      spf_outcome: None,
      spf_domain: None,
      dkim_passed_domains: Vec::new(),
      dmarc_outcome: None,
      dmarc_action: DmarcPolicyAction::None,
      dmarc_temp_err: false,
      arc_temp_err: false,
      arc_status: ArcChainStatus::None,
      entries: Vec::new(),
    }
  }

  /// Strips spoofed `Authentication-Results` headers matching `authserv_id` and
  /// prepends a freshly formatted RFC 8601 `Authentication-Results` header.
  #[must_use]
  pub fn prepend_auth_results(&self, authserv_id: &str, raw_msg: &[u8]) -> Vec<u8> {
    let stripped = strip_forged_auth_results(raw_msg, authserv_id);
    let hdr_line = format_auth_results_header(authserv_id, &self.entries);
    let mut out = Vec::with_capacity(hdr_line.len() + 2 + stripped.len());
    out.extend_from_slice(hdr_line.as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(stripped.as_ref());
    out
  }
}

/// Pluggable inbound SPF/DKIM/DMARC verifier.
pub trait InboundAuthSpi {
  /// Evaluates inbound authentication and returns the persisted result bitmask.
  fn verify(
    &self,
    peer: SocketAddr,
    helo: &str,
    sender: &str,
    raw_eml: &[u8],
  ) -> impl Future<Output = u16>;

  /// Evaluates full structured authentication and policy report.
  fn verify_report(&self, input: &InboundAuthInput<'_>) -> impl Future<Output = AuthReport> {
    async move {
      let mask = self
        .verify(input.peer, input.helo, input.sender, input.raw_eml)
        .await;
      let mut report = AuthReport::unverified();
      report.mask = mask;
      report
    }
  }
}

/// Zero-IO stub verifier used only when DNS authentication is disabled (`LocalAuthVerifier`).
///
/// Never grants DKIM/DMARC/SPF pass bits solely from unverified header text.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalAuthVerifier;

impl InboundAuthSpi for LocalAuthVerifier {
  async fn verify(&self, _peer: SocketAddr, _helo: &str, _sender: &str, _raw_eml: &[u8]) -> u16 {
    0
  }
}

/// Real DNS-backed verifier driving `mail_auth_core` SPF, DKIM, DMARC and ARC verification.
#[derive(Debug, Clone)]
pub struct DnsAuthVerifier<D: AuthDnsSpi> {
  dns: D,
  dkim_opts: DkimVerifyOpts,
  strict_dmarc_temp_err: bool,
}

impl<D: AuthDnsSpi> DnsAuthVerifier<D> {
  /// Builds one DNS-backed inbound authentication verifier with hardened defaults.
  #[must_use]
  pub fn new(dns: D) -> Self {
    Self {
      dns,
      dkim_opts: DkimVerifyOpts::default(),
      strict_dmarc_temp_err: false,
    }
  }

  /// Overrides DKIM verification policy options (minimum RSA bits, timestamp checks).
  #[must_use]
  pub fn with_dkim_opts(mut self, opts: DkimVerifyOpts) -> Self {
    self.dkim_opts = opts;
    self
  }

  /// Enables strict fail-closed handling when DMARC DNS lookups return `TempError`.
  #[must_use]
  pub fn with_strict_dmarc_temp_err(mut self, strict: bool) -> Self {
    self.strict_dmarc_temp_err = strict;
    self
  }

  /// Returns whether transient DMARC DNS errors should fail temporarily instead of accepting.
  #[must_use]
  pub const fn strict_dmarc_temp_err(&self) -> bool {
    self.strict_dmarc_temp_err
  }
}

impl<D: AuthDnsSpi> InboundAuthSpi for DnsAuthVerifier<D> {
  async fn verify(&self, peer: SocketAddr, helo: &str, sender: &str, raw_eml: &[u8]) -> u16 {
    let report = self
      .verify_report(&InboundAuthInput {
        peer,
        helo,
        sender,
        raw_eml,
      })
      .await;
    report.mask
  }

  async fn verify_report(&self, input: &InboundAuthInput<'_>) -> AuthReport {
    let mut report = AuthReport::unverified();
    let (hdr_lines, _, sep_offset) = split_header_lines(input.raw_eml);

    // 1. Evaluate SPF using MAIL FROM domain, or HELO domain for null bounce sender `<>`.
    let spf_domain =
      extract_domain_from_addr(input.sender).or_else(|| normalize_dns_domain(input.helo));
    let mut spf_pass_domain: Option<String> = None;
    if let Some(domain) = spf_domain {
      let mut eval = SpfEval::new(input.peer.ip(), domain.clone())
        .with_helo(input.helo)
        .with_sender(input.sender);
      let outcome = loop {
        match eval.step() {
          SpfStep::Done(res) => break res,
          SpfStep::NeedDns { qtype, name } => {
            let ans = match qtype {
              SpfQueryKind::Txt => match self.dns.lookup_txt(&name).await {
                Ok(recs) => SpfDnsAnswer::Txt(recs),
                Err(AuthDnsErr::NotFound) => SpfDnsAnswer::NotFound,
                Err(AuthDnsErr::TempError) => SpfDnsAnswer::TempError,
              },
              SpfQueryKind::A => match self.dns.lookup_a(&name).await {
                Ok(ips) => SpfDnsAnswer::AddrList(ips.into_iter().map(Into::into).collect()),
                Err(AuthDnsErr::NotFound) => SpfDnsAnswer::NotFound,
                Err(AuthDnsErr::TempError) => SpfDnsAnswer::TempError,
              },
              SpfQueryKind::Aaaa => match self.dns.lookup_aaaa(&name).await {
                Ok(ips) => SpfDnsAnswer::AddrList(ips.into_iter().map(Into::into).collect()),
                Err(AuthDnsErr::NotFound) => SpfDnsAnswer::NotFound,
                Err(AuthDnsErr::TempError) => SpfDnsAnswer::TempError,
              },
              SpfQueryKind::Mx => match self.dns.lookup_mx(&name).await {
                Ok(hosts) => SpfDnsAnswer::MxList(hosts),
                Err(AuthDnsErr::NotFound) => SpfDnsAnswer::NotFound,
                Err(AuthDnsErr::TempError) => SpfDnsAnswer::TempError,
              },
            };
            eval.feed_dns(ans);
          }
        }
      };
      report.spf_outcome = Some(outcome);
      report.spf_domain = Some(domain.clone());
      if outcome == SpfOutcome::Pass {
        report.mask |= AUTH_MASK_SPF_PASS;
        spf_pass_domain = Some(domain.clone());
      }
      let spf_status = map_spf_status(outcome);
      let prop = if input.sender.trim().is_empty() {
        AuthResEntry::new(AuthResMethod::Spf, spf_status).with_prop("smtp", "helo", domain)
      } else {
        AuthResEntry::new(AuthResMethod::Spf, spf_status).with_prop(
          "smtp",
          "mailfrom",
          input.sender.trim(),
        )
      };
      report.entries.push(prop);
    }

    // 2. Pre-resolve bounded DKIM and ARC selector TXT records asynchronously (`RV38_04`).
    type DkimTxtMap = IHashMap<(String, String), StdResult<String, AuthDnsErr>>;
    let (key_queries, truncated_queries) =
      collect_dkim_arc_key_queries(&hdr_lines, MAX_DKIM_KEY_QUERIES);
    let mut txt_map: DkimTxtMap = IHashMap::new();
    for (dom, sel) in key_queries {
      let qname = format!("{sel}._domainkey.{dom}");
      let resolved = match self.dns.lookup_txt(&qname).await {
        Ok(recs) => recs
          .into_iter()
          .find(|r| r.contains("v=DKIM1") || r.contains("p="))
          .ok_or(AuthDnsErr::NotFound),
        Err(err) => Err(err),
      };
      txt_map.insert((dom, sel), resolved);
    }

    // 3. Verify bounded number of DKIM signatures against preserved CRLF bytes (`RV38_04`).
    let (dkim_view, truncated_sigs) = cap_dkim_signatures(input.raw_eml, &hdr_lines, sep_offset);
    let mut passed_set: IHashSet<String> = IHashSet::new();
    let dkim_checks = verify_dkim_all(dkim_view.as_ref(), &self.dkim_opts, |dom, sel| {
      let key = (normalize_key_part(dom), normalize_key_part(sel));
      match txt_map.get(&key) {
        Some(Ok(txt)) => Ok(txt.clone()),
        Some(Err(AuthDnsErr::NotFound)) | None => Err(mail_auth_core::Error::InvalidPublicKey),
        Some(Err(AuthDnsErr::TempError)) => Err(mail_auth_core::Error::SignatureMismatch),
      }
    });
    for check in dkim_checks {
      match (&check.sig, &check.result) {
        (Ok(sig), Ok(())) => {
          let dom_norm = normalize_key_part(sig.domain);
          if passed_set.insert(dom_norm.clone()) {
            report.dkim_passed_domains.push(dom_norm.clone());
          }
          report.mask |= AUTH_MASK_DKIM_PASS;
          report.entries.push(
            AuthResEntry::new(AuthResMethod::Dkim, AuthResStatus::Pass)
              .with_prop("header", "d", dom_norm)
              .with_prop("header", "s", normalize_key_part(sig.selector)),
          );
        }
        (Ok(sig), Err(err)) => {
          let dom_norm = normalize_key_part(sig.domain);
          let key = (dom_norm.clone(), normalize_key_part(sig.selector));
          let status = if matches!(txt_map.get(&key), Some(Err(AuthDnsErr::TempError))) {
            AuthResStatus::TempError
          } else {
            AuthResStatus::Fail
          };
          report.entries.push(
            AuthResEntry::new(AuthResMethod::Dkim, status)
              .with_reason(err.to_string())
              .with_prop("header", "d", dom_norm)
              .with_prop("header", "s", normalize_key_part(sig.selector)),
          );
        }
        (Err(err), _) => {
          report.entries.push(
            AuthResEntry::new(AuthResMethod::Dkim, AuthResStatus::PermError)
              .with_reason(err.to_string()),
          );
        }
      }
    }
    if truncated_queries || truncated_sigs {
      report.entries.push(
        AuthResEntry::new(AuthResMethod::Dkim, AuthResStatus::PermError)
          .with_reason("dkim signature evaluation limit exceeded"),
      );
    }

    // 4. Verify RFC 8617 ARC chain while distinguishing DNS TempError from signature failure (`RV38_04`).
    let saw_arc_temp_err = Cell::new(false);
    let arc_res = verify_arc(input.raw_eml, |dom, sel| {
      let key = (normalize_key_part(dom), normalize_key_part(sel));
      match txt_map.get(&key) {
        Some(Ok(txt)) => Ok(txt.clone()),
        Some(Err(AuthDnsErr::NotFound)) | None => Err(mail_auth_core::Error::InvalidPublicKey),
        Some(Err(AuthDnsErr::TempError)) => {
          saw_arc_temp_err.set(true);
          Err(mail_auth_core::Error::SignatureMismatch)
        }
      }
    });
    if saw_arc_temp_err.get() {
      report.arc_temp_err = true;
      report.arc_status = ArcChainStatus::None;
      report.entries.push(AuthResEntry::new(
        AuthResMethod::Arc,
        AuthResStatus::TempError,
      ));
    } else {
      let arc_status = arc_res.unwrap_or(ArcChainStatus::Fail);
      report.arc_status = arc_status;
      let arc_auth_status = match arc_status {
        ArcChainStatus::None => AuthResStatus::None,
        ArcChainStatus::Pass => {
          report.mask |= AUTH_MASK_ARC_PASS;
          AuthResStatus::Pass
        }
        ArcChainStatus::Fail => AuthResStatus::Fail,
      };
      report
        .entries
        .push(AuthResEntry::new(AuthResMethod::Arc, arc_auth_status));
    }

    // 5. Evaluate DMARC RFC 9989 tree walk; multi/conflicting From headers NEVER fail open (`RV38_04`).
    match evaluate_header_from_domain(&hdr_lines) {
      FromHeaderEval::Single(from_domain) => {
        let dkim_refs: Vec<&str> = report
          .dkim_passed_domains
          .iter()
          .map(String::as_str)
          .collect();
        let mut eval = DmarcEval::new(&from_domain, &dkim_refs, spf_pass_domain.as_deref());
        let outcome = loop {
          match eval.step() {
            DmarcStep::Done(out) => break out,
            DmarcStep::NeedDns { name } => {
              let ans = match self.dns.lookup_txt(&name).await {
                Ok(recs) => DmarcDnsAnswer::Txt(recs),
                Err(AuthDnsErr::NotFound) => DmarcDnsAnswer::NotFound,
                Err(AuthDnsErr::TempError) => DmarcDnsAnswer::TempError,
              };
              eval.feed_dns(ans);
            }
          }
        };
        match &outcome {
          DmarcEvalOutcome::Policy { result, .. } => {
            if result.pass {
              report.mask |= AUTH_MASK_DMARC_PASS;
              report.dmarc_action = DmarcPolicyAction::None;
              report.entries.push(
                AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::Pass).with_prop(
                  "header",
                  "from",
                  from_domain.clone(),
                ),
              );
            } else {
              report.dmarc_action = result.disposition;
              let entry = AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::Fail).with_prop(
                "header",
                "from",
                from_domain.clone(),
              );
              let entry = match result.disposition {
                DmarcPolicyAction::Reject => entry.with_reason("p=reject"),
                DmarcPolicyAction::Quarantine => entry.with_reason("p=quarantine"),
                DmarcPolicyAction::None => entry.with_reason("p=none"),
              };
              report.entries.push(entry);
            }
          }
          DmarcEvalOutcome::TempError => {
            report.dmarc_temp_err = true;
            report.entries.push(
              AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::TempError).with_prop(
                "header",
                "from",
                from_domain,
              ),
            );
          }
          DmarcEvalOutcome::MultipleRecords => {
            report.entries.push(
              AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::PermError).with_prop(
                "header",
                "from",
                from_domain,
              ),
            );
          }
          DmarcEvalOutcome::NoPolicy => {
            report.entries.push(
              AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::None).with_prop(
                "header",
                "from",
                from_domain,
              ),
            );
          }
        }
        report.dmarc_outcome = Some(outcome);
      }
      FromHeaderEval::AmbiguousOrMalformed => {
        report.dmarc_action = DmarcPolicyAction::Reject;
        report.entries.push(
          AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::PermError)
            .with_reason("multiple or malformed From headers"),
        );
      }
      FromHeaderEval::Missing => {
        report.entries.push(
          AuthResEntry::new(AuthResMethod::Dmarc, AuthResStatus::PermError)
            .with_reason("missing From header"),
        );
      }
    }

    report
  }
}

enum FromHeaderEval {
  Single(String),
  AmbiguousOrMalformed,
  Missing,
}

fn evaluate_header_from_domain(hdrs: &[HeaderSlice<'_>]) -> FromHeaderEval {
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
    let addrs = extract_mailbox_addresses(val);
    if addrs.len() != 1 {
      return FromHeaderEval::AmbiguousOrMalformed;
    }
    let Some(dom) = extract_domain_from_addr(&addrs[0]) else {
      return FromHeaderEval::AmbiguousOrMalformed;
    };
    if found_domain.is_some() {
      // Multiple RFC 5322 `From:` headers violate RFC 5322 §3.6 / RFC 7489 DMARC syntax.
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

fn cap_dkim_signatures<'a>(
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

fn map_spf_status(outcome: SpfOutcome) -> AuthResStatus {
  match outcome {
    SpfOutcome::Pass => AuthResStatus::Pass,
    SpfOutcome::Fail => AuthResStatus::Fail,
    SpfOutcome::SoftFail => AuthResStatus::SoftFail,
    SpfOutcome::Neutral => AuthResStatus::Neutral,
    SpfOutcome::None => AuthResStatus::None,
    SpfOutcome::TempError => AuthResStatus::TempError,
    SpfOutcome::PermError => AuthResStatus::PermError,
  }
}

fn normalize_key_part(raw: &str) -> String {
  raw.trim().trim_end_matches('.').to_ascii_lowercase()
}

fn normalize_dns_domain(raw: &str) -> Option<String> {
  let clean = raw
    .trim()
    .trim_start_matches('[')
    .trim_end_matches(']')
    .trim_end_matches('.');
  if clean.is_empty() || !clean.contains('.') {
    return None;
  }
  anydb_mail_core::normalize_domain(clean).ok()
}

fn extract_domain_from_addr(addr: &str) -> Option<String> {
  let clean = addr.trim().trim_start_matches('<').trim_end_matches('>');
  let (_, domain) = clean.rsplit_once('@')?;
  anydb_mail_core::normalize_domain(domain).ok()
}

type DkimKeyPairList = Vec<(String, String)>;

fn collect_dkim_arc_key_queries(hdrs: &[HeaderSlice<'_>], limit: usize) -> (DkimKeyPairList, bool) {
  let mut seen: IHashSet<(String, String)> = IHashSet::new();
  let mut out = Vec::new();
  let mut truncated = false;
  for hdr in hdrs {
    if !hdr.name.eq_ignore_ascii_case(b"dkim-signature")
      && !hdr.name.eq_ignore_ascii_case(b"arc-message-signature")
      && !hdr.name.eq_ignore_ascii_case(b"arc-seal")
    {
      continue;
    }
    let Some(val_str) = header_value_str(hdr) else {
      continue;
    };
    let mut d_tag: Option<String> = None;
    let mut s_tag: Option<String> = None;
    for part in val_str.split(';') {
      let Some((k, v)) = part.split_once('=') else {
        continue;
      };
      let k_clean: String = k.chars().filter(|c| !c.is_whitespace()).collect();
      if k_clean.eq_ignore_ascii_case("d") {
        let val: String = v.chars().filter(|c| !c.is_whitespace()).collect();
        if !val.is_empty() {
          d_tag = Some(normalize_key_part(&val));
        }
      } else if k_clean.eq_ignore_ascii_case("s") {
        let val: String = v.chars().filter(|c| !c.is_whitespace()).collect();
        if !val.is_empty() {
          s_tag = Some(normalize_key_part(&val));
        }
      }
    }
    if let (Some(d), Some(s)) = (d_tag, s_tag)
      && !seen.contains(&(d.clone(), s.clone()))
    {
      if out.len() >= limit {
        truncated = true;
        continue;
      }
      seen.insert((d.clone(), s.clone()));
      out.push((d, s));
    }
  }
  (out, truncated)
}

/// Extracts normalized `local@domain` email addresses from an RFC 5322 address header value.
pub(crate) fn extract_mailbox_addresses(val: &str) -> Vec<String> {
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
  parts.push(&val[start..]);

  for raw in parts {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
      continue;
    }
    let candidate = if let Some(lt) = trimmed.rfind('<')
      && let Some(rel_gt) = trimmed[lt + 1..].find('>')
    {
      &trimmed[lt + 1..lt + 1 + rel_gt]
    } else {
      trimmed
    };
    if let Ok(Some((local, dom))) = split_mailbox(candidate) {
      out.push(format!("{local}@{dom}"));
    }
  }
  out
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
