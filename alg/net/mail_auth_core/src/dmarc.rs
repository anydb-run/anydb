//! Zero-regex RFC 7489 / RFC 9989 DMARC policy parser, URI validator,
//! alignment evaluator, and 8-query DNS tree-walk state machine (`verify` feature).

use crate::{
  ascii::{match_domain_suffix_ascii_ci, strip_prefix_ascii_ci},
  dkim::canon::for_each_unique_tag,
  error::{Error, Result},
};

/// Maximum DNS TXT queries allowed during an RFC 9989 DMARC tree walk.
pub const DMARC_MAX_TREE_WALK: usize = 8;

/// DMARC identifier alignment mode (`adkim` / `aspf`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DmarcAlignMode {
  #[default]
  Relaxed,
  Strict,
}

/// DMARC policy disposition (`p` / `sp` / `np`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmarcPolicyAction {
  None,
  Quarantine,
  Reject,
}

/// RFC 9989 Public Suffix Domain (`psd=`) assertion tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DmarcPsd {
  #[default]
  Unknown,
  Yes,
  No,
}

/// Parsed `v=DMARC1` DNS TXT policy record (RFC 7489 + RFC 9989 tags).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmarcPolicy {
  pub policy: DmarcPolicyAction,
  pub subdomain_policy: Option<DmarcPolicyAction>,
  pub np_policy: Option<DmarcPolicyAction>,
  pub psd: DmarcPsd,
  pub testing: bool,
  pub adkim: DmarcAlignMode,
  pub aspf: DmarcAlignMode,
  pub pct: u8,
  pub rua_li: Vec<String>,
  pub ruf_li: Vec<String>,
}

/// Evaluation parameters for sampled RFC 7489 / RFC 9989 DMARC policy enforcement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DmarcEvalOpts {
  pub is_subdomain: bool,
  pub is_nxdomain: bool,
  pub bucket: u8,
}

/// Alignment and disposition result produced by [`DmarcPolicy`] evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DmarcResult {
  pub dkim_aligned: bool,
  pub spf_aligned: bool,
  pub pass: bool,
  pub disposition: DmarcPolicyAction,
}

enum DmarcTxtMatch<'a> {
  None,
  Single(&'a str),
  Multiple,
}

fn select_dmarc_txt_inner<'a>(txt_li: &[&'a str]) -> DmarcTxtMatch<'a> {
  let mut matched: Option<&'a str> = None;
  for &txt in txt_li {
    let trimmed = txt.trim_start();
    if let Some(rest) = trimmed.strip_prefix("v=DMARC1")
      && (rest.is_empty()
        || rest.starts_with(';')
        || rest.starts_with(|c: char| c.is_ascii_whitespace()))
    {
      if matched.is_some() {
        return DmarcTxtMatch::Multiple;
      }
      matched = Some(txt);
    }
  }
  match matched {
    Some(raw) => DmarcTxtMatch::Single(raw),
    None => DmarcTxtMatch::None,
  }
}

/// Selects the unique `v=DMARC1` TXT record from a DNS TXT answer set.
///
/// Ignores unrelated TXT records. Returns `Ok(None)` when no DMARC record is
/// present and `Err(Error::DmarcMultipleRecords)` when more than one exists.
pub fn select_dmarc_txt<'a>(txt_li: &[&'a str]) -> Result<Option<&'a str>> {
  match select_dmarc_txt_inner(txt_li) {
    DmarcTxtMatch::None => Ok(None),
    DmarcTxtMatch::Single(raw) => Ok(Some(raw)),
    DmarcTxtMatch::Multiple => Err(Error::DmarcMultipleRecords),
  }
}

impl DmarcPolicy {
  /// Parses a DMARC DNS TXT record (`v=DMARC1; p=...; ...`) without regular expressions.
  pub fn parse(raw: &str) -> Result<Self> {
    let mut policy: Option<DmarcPolicyAction> = None;
    let mut subdomain_policy: Option<DmarcPolicyAction> = None;
    let mut np_policy: Option<DmarcPolicyAction> = None;
    let mut psd = DmarcPsd::Unknown;
    let mut testing = false;
    let mut adkim = DmarcAlignMode::Relaxed;
    let mut aspf = DmarcAlignMode::Relaxed;
    let mut pct = 100u8;
    let mut rua_li = Vec::new();
    let mut ruf_li = Vec::new();

    let mut is_first = true;
    for_each_unique_tag(
      raw,
      str::trim,
      || Error::DmarcSyntax,
      || Error::DmarcDuplicateTag,
      |name, val| {
        if val.is_empty() {
          return Err(Error::DmarcSyntax);
        }
        if is_first {
          if !name.eq_ignore_ascii_case("v") || val != "DMARC1" {
            return Err(Error::DmarcInvalidVersion);
          }
          is_first = false;
          return Ok(());
        }
        if name.eq_ignore_ascii_case("v") {
          return Err(Error::DmarcDuplicateTag);
        } else if name.eq_ignore_ascii_case("p") {
          policy = Some(parse_action(val)?);
        } else if name.eq_ignore_ascii_case("sp") {
          subdomain_policy = Some(parse_action(val)?);
        } else if name.eq_ignore_ascii_case("np") {
          np_policy = Some(parse_action(val)?);
        } else if name.eq_ignore_ascii_case("psd") {
          psd = parse_psd(val)?;
        } else if name.eq_ignore_ascii_case("t") {
          testing = parse_testing(val)?;
        } else if name.eq_ignore_ascii_case("adkim") {
          adkim = parse_align_mode(val)?;
        } else if name.eq_ignore_ascii_case("aspf") {
          aspf = parse_align_mode(val)?;
        } else if name.eq_ignore_ascii_case("pct") {
          pct = parse_pct(val)?;
        } else if name.eq_ignore_ascii_case("rua") {
          rua_li = parse_uri_li(val)?;
        } else if name.eq_ignore_ascii_case("ruf") {
          ruf_li = parse_uri_li(val)?;
        }
        Ok(())
      },
    )?;

    if is_first {
      return Err(Error::DmarcInvalidVersion);
    }

    Ok(Self {
      policy: policy.ok_or(Error::DmarcMissingTag)?,
      subdomain_policy,
      np_policy,
      psd,
      testing,
      adkim,
      aspf,
      pct,
      rua_li,
      ruf_li,
    })
  }

  /// Evaluates DKIM and SPF alignment against `header_from` using a caller-supplied
  /// organizational domain extractor.
  pub fn evaluate(
    &self,
    header_from: &str,
    dkim_domain_li: &[&str],
    spf_domain: Option<&str>,
    is_subdomain: bool,
    org_domain_fn: impl Fn(&str) -> &str,
  ) -> DmarcResult {
    let dkim_aligned = dkim_domain_li
      .iter()
      .any(|d| check_domain_align(header_from, d, self.adkim, &org_domain_fn));
    let spf_aligned =
      spf_domain.is_some_and(|d| check_domain_align(header_from, d, self.aspf, &org_domain_fn));
    let pass = dkim_aligned || spf_aligned;

    let disposition = if pass || self.testing {
      DmarcPolicyAction::None
    } else if is_subdomain {
      self.subdomain_policy.unwrap_or(self.policy)
    } else {
      self.policy
    };

    DmarcResult {
      dkim_aligned,
      spf_aligned,
      pass,
      disposition,
    }
  }

  /// Evaluates alignment with RFC 9989 `np=`, `t=`, and `pct=` sampling options.
  pub fn evaluate_sampled(
    &self,
    header_from: &str,
    dkim_domain_li: &[&str],
    spf_domain: Option<&str>,
    opts: DmarcEvalOpts,
    org_domain_fn: impl Fn(&str) -> &str,
  ) -> DmarcResult {
    let dkim_aligned = dkim_domain_li
      .iter()
      .any(|d| check_domain_align(header_from, d, self.adkim, &org_domain_fn));
    let spf_aligned =
      spf_domain.is_some_and(|d| check_domain_align(header_from, d, self.aspf, &org_domain_fn));
    let pass = dkim_aligned || spf_aligned;

    let raw_action = if opts.is_nxdomain {
      self.np_policy.unwrap_or_else(|| {
        if opts.is_subdomain {
          self.subdomain_policy.unwrap_or(self.policy)
        } else {
          self.policy
        }
      })
    } else if opts.is_subdomain {
      self.subdomain_policy.unwrap_or(self.policy)
    } else {
      self.policy
    };

    let disposition = if pass || self.testing || !self.should_apply_pct(opts.bucket) {
      DmarcPolicyAction::None
    } else {
      raw_action
    };

    DmarcResult {
      dkim_aligned,
      spf_aligned,
      pass,
      disposition,
    }
  }

  /// Evaluates alignment using the built-in two-label `fallback_org_domain` extractor.
  pub fn evaluate_default(
    &self,
    header_from: &str,
    dkim_domain_li: &[&str],
    spf_domain: Option<&str>,
    is_subdomain: bool,
  ) -> DmarcResult {
    self.evaluate(
      header_from,
      dkim_domain_li,
      spf_domain,
      is_subdomain,
      fallback_org_domain,
    )
  }

  /// Returns whether a message falling in `bucket` (`0..100`) is subject to this policy's `pct`.
  pub const fn should_apply_pct(&self, bucket: u8) -> bool {
    bucket < self.pct
  }
}

/// DNS answer fed into [`DmarcEval::feed_dns`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmarcDnsAnswer {
  Txt(Vec<String>),
  NotFound,
  TempError,
}

/// Step returned by [`DmarcEval::step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmarcStep {
  /// Caller must query TXT records at `name` (`_dmarc.<candidate>`).
  NeedDns { name: String },
  /// Tree walk completed with resolved policy, organizational domain, and evaluation result.
  Done(DmarcEvalOutcome),
}

/// Final disposition produced by [`DmarcEval`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmarcEvalOutcome {
  /// No DMARC policy discovered along the tree walk.
  NoPolicy,
  /// A single `v=DMARC1` TXT record found at a queried domain failed syntax validation.
  InvalidRecord(Error),
  /// Multiple `v=DMARC1` TXT records found at a domain in the walk.
  MultipleRecords,
  /// Transient DNS lookup failure aborted policy discovery.
  TempError,
  /// Policy discovered and evaluated against the supplied DKIM/SPF identifiers.
  Policy {
    policy_domain: String,
    org_domain: String,
    policy: DmarcPolicy,
    result: DmarcResult,
  },
}

/// Zero-IO step-driven RFC 9989 DMARC DNS tree walk evaluator (up to 8 queries).
///
/// Walks from `header_from` upward through parent labels (bounded by
/// [`DMARC_MAX_TREE_WALK`]), discovering exact or parent DMARC records as well
/// as `psd=y` boundaries so multi-label public suffixes (`co.uk`, etc.) never
/// align distinct registrable domains (`evil.co.uk` vs `victim.co.uk`).
pub struct DmarcEval {
  header_from: String,
  dkim_domain_li: Vec<String>,
  spf_domain: Option<String>,
  is_nxdomain: bool,
  pct_bucket: u8,
  candidate_li: Vec<String>,
  idx: usize,
  /// `(candidate_index, policy)` for records observed along the walk.
  found_li: Vec<(usize, DmarcPolicy)>,
  done: Option<DmarcEvalOutcome>,
}

impl DmarcEval {
  /// Builds a tree-walk evaluator for `header_from` using discovered DKIM `d=`
  /// domains and optional SPF domain.
  pub fn new(header_from: &str, dkim_domain_li: &[&str], spf_domain: Option<&str>) -> Self {
    let from_clean = header_from
      .trim()
      .trim_end_matches('.')
      .to_ascii_lowercase();
    let candidate_li = build_tree_candidates(&from_clean);
    let done = if candidate_li.is_empty() {
      Some(DmarcEvalOutcome::NoPolicy)
    } else {
      None
    };
    Self {
      header_from: from_clean,
      dkim_domain_li: dkim_domain_li.iter().map(|d| (*d).to_owned()).collect(),
      spf_domain: spf_domain.map(ToOwned::to_owned),
      is_nxdomain: false,
      pct_bucket: 0,
      candidate_li,
      idx: 0,
      found_li: Vec::new(),
      done,
    }
  }

  /// Marks whether the `From` domain was NXDOMAIN so `np=` policy applies if published.
  pub fn with_nxdomain(mut self, nx: bool) -> Self {
    self.is_nxdomain = nx;
    self
  }

  /// Sets the `0..100` deterministic sampling bucket applied against `pct=`.
  pub fn with_pct_bucket(mut self, bucket: u8) -> Self {
    self.pct_bucket = bucket;
    self
  }

  /// Advances the state machine and returns the next `_dmarc.<domain>` TXT lookup or final outcome.
  pub fn step(&self) -> DmarcStep {
    if let Some(outcome) = &self.done {
      return DmarcStep::Done(outcome.clone());
    }
    if let Some(dom) = self.candidate_li.get(self.idx) {
      return DmarcStep::NeedDns {
        name: format!("_dmarc.{dom}"),
      };
    }
    DmarcStep::Done(DmarcEvalOutcome::NoPolicy)
  }

  /// Feeds the DNS TXT answer for the pending query returned by [`Self::step`].
  pub fn feed_dns(&mut self, ans: DmarcDnsAnswer) {
    if self.done.is_some() {
      return;
    }
    match ans {
      DmarcDnsAnswer::TempError => {
        self.done = Some(DmarcEvalOutcome::TempError);
        return;
      }
      DmarcDnsAnswer::NotFound => {}
      DmarcDnsAnswer::Txt(records) => {
        let refs: Vec<&str> = records.iter().map(String::as_str).collect();
        match select_dmarc_txt_inner(&refs) {
          DmarcTxtMatch::Single(raw) => match DmarcPolicy::parse(raw) {
            Ok(pol) => self.found_li.push((self.idx, pol)),
            Err(err) => {
              if self.found_li.is_empty() {
                // RFC 7489 section 6.6.3: a syntactically invalid record at the queried
                // domain stops discovery without falling back to parent domains.
                self.done = Some(DmarcEvalOutcome::InvalidRecord(err));
              } else {
                self.finalize_walk();
              }
              return;
            }
          },
          DmarcTxtMatch::None => {}
          DmarcTxtMatch::Multiple => {
            self.done = Some(DmarcEvalOutcome::MultipleRecords);
            return;
          }
        }
      }
    }

    // Check early-stop once we observed a PSD boundary above an existing policy,
    // or a PSD record directly above the current label when exact domain had none.
    let just_found_psd = self
      .found_li
      .last()
      .is_some_and(|(pos, pol)| *pos == self.idx && pol.psd == DmarcPsd::Yes);
    self.idx += 1;

    if just_found_psd || self.idx >= self.candidate_li.len() {
      self.finalize_walk();
    }
  }

  fn finalize_walk(&mut self) {
    self.finalize_inner(None);
  }

  fn finalize_inner(&mut self, org_domain_fn: Option<&dyn Fn(&str) -> &str>) {
    // Choose the policy closest to header_from (smallest candidate index).
    let Some((pol_idx, policy)) = self.found_li.first().cloned() else {
      self.done = Some(DmarcEvalOutcome::NoPolicy);
      return;
    };
    let policy_domain = self.candidate_li[pol_idx].clone();

    // Determine organizational domain:
    // 1) If a parent record explicitly asserts `psd=y`, org_domain is 1 label below that PSD.
    // 2) Else if an explicit org_domain callback (PSL) is provided, use it.
    // 3) Else the policy domain discovered via tree walk is the organizational boundary
    //    unless it has `psd=y` itself.
    let org_domain = if let Some((psd_idx, _)) = self
      .found_li
      .iter()
      .find(|(idx, pol)| *idx > 0 && pol.psd == DmarcPsd::Yes)
    {
      self.candidate_li[psd_idx - 1].clone()
    } else if let Some(psl) = org_domain_fn {
      psl(&self.header_from)
        .trim_end_matches('.')
        .to_ascii_lowercase()
    } else {
      policy_domain.clone()
    };

    let is_subdomain = self.header_from != org_domain;
    let dkim_refs: Vec<&str> = self.dkim_domain_li.iter().map(String::as_str).collect();
    let result = policy.evaluate_sampled(
      &self.header_from,
      &dkim_refs,
      self.spf_domain.as_deref(),
      DmarcEvalOpts {
        is_subdomain,
        is_nxdomain: self.is_nxdomain,
        bucket: self.pct_bucket,
      },
      |dom| {
        if let Some(psl) = org_domain_fn {
          psl(dom)
        } else {
          // Without an external PSL, match strict subtree under the discovered org_domain:
          // any candidate that equals or is a subdomain of `org_domain` shares `org_domain`;
          // outside domains (such as `evil.co.uk` when org_domain is `victim.co.uk`) return
          // themselves so they never align!
          let clean = dom.trim().trim_end_matches('.');
          match_domain_suffix_ascii_ci(clean, &org_domain).unwrap_or(clean)
        }
      },
    );

    self.done = Some(DmarcEvalOutcome::Policy {
      policy_domain,
      org_domain,
      policy,
      result,
    });
  }
}

/// Builds RFC 9989 §4.10 candidate domain list capped at [`DMARC_MAX_TREE_WALK`] queries.
fn build_tree_candidates(domain: &str) -> Vec<String> {
  if domain.is_empty() {
    return Vec::new();
  }
  let labels: Vec<&str> = domain.split('.').filter(|l| !l.is_empty()).collect();
  if labels.is_empty() {
    return Vec::new();
  }
  if labels.len() == 1 {
    return vec![labels[0].to_owned()];
  }

  let mut out = Vec::with_capacity(DMARC_MAX_TREE_WALK);
  out.push(labels.join("."));

  // Stop above 2-label candidates (do not query single-label TLDs in normal walk),
  // jumping to the top `DMARC_MAX_TREE_WALK - 1` parent levels when depth > 8.
  let max_parents = DMARC_MAX_TREE_WALK - 1;
  let last_two_start = labels.len().saturating_sub(2);
  let start_idx = if last_two_start > max_parents {
    last_two_start - max_parents + 1
  } else {
    1
  };
  for idx in start_idx..=last_two_start {
    out.push(labels[idx..].join("."));
  }
  out
}

/// Lightweight fallback organizational domain extractor returning the last two DNS labels.
pub fn fallback_org_domain(domain: &str) -> &str {
  let clean = domain.trim_end_matches('.');
  let mut dot_count = 0usize;
  for (idx, b) in clean.bytes().enumerate().rev() {
    if b == b'.' {
      dot_count += 1;
      if dot_count == 2 {
        return &clean[idx + 1..];
      }
    }
  }
  clean
}

/// Checks strict or relaxed organizational domain alignment between `header_from` and `auth_domain`.
pub fn check_domain_align(
  header_from: &str,
  auth_domain: &str,
  mode: DmarcAlignMode,
  org_domain_fn: impl Fn(&str) -> &str,
) -> bool {
  let from_clean = header_from.trim().trim_end_matches('.');
  let auth_clean = auth_domain.trim().trim_end_matches('.');
  if from_clean.is_empty() || auth_clean.is_empty() {
    return false;
  }
  match mode {
    DmarcAlignMode::Strict => from_clean.eq_ignore_ascii_case(auth_clean),
    DmarcAlignMode::Relaxed => {
      let from_org = org_domain_fn(from_clean).trim_end_matches('.');
      let auth_org = org_domain_fn(auth_clean).trim_end_matches('.');
      !from_org.is_empty() && from_org.eq_ignore_ascii_case(auth_org)
    }
  }
}

fn parse_action(val: &str) -> Result<DmarcPolicyAction> {
  if val.eq_ignore_ascii_case("none") {
    Ok(DmarcPolicyAction::None)
  } else if val.eq_ignore_ascii_case("quarantine") {
    Ok(DmarcPolicyAction::Quarantine)
  } else if val.eq_ignore_ascii_case("reject") {
    Ok(DmarcPolicyAction::Reject)
  } else {
    Err(Error::DmarcInvalidValue)
  }
}

fn parse_psd(val: &str) -> Result<DmarcPsd> {
  if val.eq_ignore_ascii_case("u") {
    Ok(DmarcPsd::Unknown)
  } else if val.eq_ignore_ascii_case("y") {
    Ok(DmarcPsd::Yes)
  } else if val.eq_ignore_ascii_case("n") {
    Ok(DmarcPsd::No)
  } else {
    Err(Error::DmarcInvalidValue)
  }
}

fn parse_testing(val: &str) -> Result<bool> {
  if val.eq_ignore_ascii_case("y") {
    Ok(true)
  } else if val.eq_ignore_ascii_case("n") {
    Ok(false)
  } else {
    Err(Error::DmarcInvalidValue)
  }
}

fn parse_align_mode(val: &str) -> Result<DmarcAlignMode> {
  if val.eq_ignore_ascii_case("r") {
    Ok(DmarcAlignMode::Relaxed)
  } else if val.eq_ignore_ascii_case("s") {
    Ok(DmarcAlignMode::Strict)
  } else {
    Err(Error::DmarcInvalidValue)
  }
}

fn parse_pct(val: &str) -> Result<u8> {
  if !val.bytes().all(|b| b.is_ascii_digit()) {
    return Err(Error::DmarcInvalidValue);
  }
  let pct = val.parse::<u8>().map_err(|_| Error::DmarcInvalidValue)?;
  if pct > 100 {
    return Err(Error::DmarcInvalidValue);
  }
  Ok(pct)
}

/// Validates RFC 7489 / RFC 9989 DMARC report URI list: `mailto:<local>@<domain>[!<size>[k|m|g|t]]`.
fn parse_uri_li(val: &str) -> Result<Vec<String>> {
  let mut out = Vec::new();
  for item in val.split(',') {
    let uri = item.trim();
    if uri.is_empty()
      || uri
        .bytes()
        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
      return Err(Error::DmarcInvalidValue);
    }
    let (addr_part, size_part) = match uri.split_once('!') {
      Some((a, s)) => (a, Some(s)),
      None => (uri, None),
    };
    let Some(mailbox) = strip_prefix_ascii_ci(addr_part, "mailto:") else {
      return Err(Error::DmarcInvalidValue);
    };
    let (local, dom) = mailbox.split_once('@').ok_or(Error::DmarcInvalidValue)?;
    if local.is_empty() || dom.is_empty() || dom.contains('@') || !dom.contains('.') {
      return Err(Error::DmarcInvalidValue);
    }
    if let Some(sz) = size_part
      && !valid_uri_size(sz)
    {
      return Err(Error::DmarcInvalidValue);
    }
    out.push(uri.to_owned());
  }
  Ok(out)
}

fn valid_uri_size(sz: &str) -> bool {
  if sz.is_empty() {
    return false;
  }
  let last = sz.as_bytes()[sz.len() - 1];
  let digits = if matches!(last.to_ascii_lowercase(), b'k' | b'm' | b'g' | b't') {
    &sz[..sz.len() - 1]
  } else {
    sz
  };
  !digits.is_empty()
    && digits.bytes().all(|b| b.is_ascii_digit())
    && digits.parse::<u64>().is_ok_and(|n| n > 0)
}
