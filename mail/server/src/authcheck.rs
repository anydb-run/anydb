//! Real DNS-backed SPF, DKIM, DMARC, ARC and RFC 8601 Authentication-Results verification (`ML15`, `RV38_04`).

use core::{
  cell::Cell,
  future::Future,
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as StdResult,
};
use std::net::SocketAddr;

use ihash::{HashMap as IHashMap, HashMapExt as _, HashSet as IHashSet, HashSetExt as _};
use mail_auth_core::{
  ArcChainStatus, AuthResEntry, AuthResMethod, AuthResStatus, DkimVerifyOpts, DmarcDnsAnswer,
  DmarcEval, DmarcEvalOutcome, DmarcPolicyAction, DmarcStep, SpfDnsAnswer, SpfEval, SpfOutcome,
  SpfQueryKind, SpfStep, format_auth_results_header, verify_arc, verify_dkim_all,
};

pub(crate) use crate::authcheck_hdr::extract_mailbox_addresses;
use crate::{
  authcheck_hdr::{
    FromHeaderEval, cap_dkim_signatures, collect_dkim_and_arc_key_queries,
    evaluate_header_from_domain, extract_domain_from_addr, normalize_dns_domain,
    normalize_key_part, strip_forged_auth_results,
  },
  util::split_header_lines,
};

/// SPF pass flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_SPF_PASS: u16 = 1 << 0;
/// DKIM pass flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_DKIM_PASS: u16 = 1 << 1;
/// DMARC pass flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_DMARC_PASS: u16 = 1 << 2;
/// ARC valid chain flag bit in `MessageRecord.auth_result_mask`.
pub const AUTH_MASK_ARC_PASS: u16 = 1 << 3;

/// Hard upper bound on unique `(d=, s=)` DNS TXT lookups for `DKIM-Signature` (`RV38_04`, `RV58_03`).
pub const MAX_DKIM_KEY_QUERIES: usize = 10;
/// Independent hard upper bound on unique `(d=, s=)` DNS TXT lookups for ARC headers (`RV58_03`).
pub const MAX_ARC_KEY_QUERIES: usize = 10;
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
  /// Authenticated `header.from` domain when DMARC passed (`RV58_01`).
  pub dmarc_from_domain: Option<String>,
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
      dmarc_from_domain: None,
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

    // 2. Pre-resolve bounded DKIM and ARC selector TXT records with independent quotas (`RV58_03`).
    type DkimTxtMap = IHashMap<(String, String), StdResult<String, AuthDnsErr>>;
    let key_plan =
      collect_dkim_and_arc_key_queries(&hdr_lines, MAX_DKIM_KEY_QUERIES, MAX_ARC_KEY_QUERIES);
    let mut txt_map: DkimTxtMap = IHashMap::new();
    for (dom, sel) in key_plan
      .dkim_queries
      .into_iter()
      .chain(key_plan.arc_queries)
    {
      if txt_map.contains_key(&(dom.clone(), sel.clone())) {
        continue;
      }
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
          let (status, reason) = if matches!(txt_map.get(&key), Some(Err(AuthDnsErr::TempError))) {
            (
              AuthResStatus::TempError,
              "dns lookup temporary error".to_owned(),
            )
          } else {
            (AuthResStatus::Fail, err.to_string())
          };
          report.entries.push(
            AuthResEntry::new(AuthResMethod::Dkim, status)
              .with_reason(reason)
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
    if key_plan.dkim_truncated || truncated_sigs {
      report.entries.push(
        AuthResEntry::new(AuthResMethod::Dkim, AuthResStatus::PermError)
          .with_reason("dkim signature evaluation limit exceeded"),
      );
    }

    // 4. Verify RFC 8617 ARC chain with isolated ARC DNS quota (`RV38_04`, `RV58_03`).
    if key_plan.arc_truncated {
      report.arc_status = ArcChainStatus::None;
      report.entries.push(
        AuthResEntry::new(AuthResMethod::Arc, AuthResStatus::PermError)
          .with_reason("arc key lookup limit exceeded"),
      );
    } else {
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
        report.entries.push(
          AuthResEntry::new(AuthResMethod::Arc, AuthResStatus::TempError)
            .with_reason("dns lookup temporary error"),
        );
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
              report.dmarc_from_domain = Some(from_domain.clone());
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
