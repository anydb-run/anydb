//! Compiled user policy: ordered selectors, peer-host rules and persistence.

use anydb_base::{AuthCredential, EngineKind, RoleId, TenantId};
use anydb_tenant::AclRecord;
use hipstr::LocalHipStr;

use super::{
  host::{canonical_host, host_match, validate_host_pattern},
  selector::{AclSelector, PERM_ALL},
};
use crate::error::{Error, Result};

/// Clause bit marking an allowing rule.
pub const ACL_FLAG_ALLOW: u64 = 1 << 0;
/// Clause bit marking a key-pattern rule.
pub const ACL_FLAG_KEY: u64 = 1 << 1;
/// Clause bit marking a command-category rule.
pub const ACL_FLAG_CATEGORY: u64 = 1 << 2;
/// Clause bit marking a command-name rule.
pub const ACL_FLAG_COMMAND: u64 = 1 << 3;
/// Clause bit marking a peer-host rule.
pub const ACL_FLAG_HOST: u64 = 1 << 4;
/// Clause bit marking a logical database rule.
pub const ACL_FLAG_DB: u64 = 1 << 5;
/// Clause bit marking a Pub/Sub channel pattern rule.
pub const ACL_FLAG_CHANNEL: u64 = 1 << 6;

/// One peer-host rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HostRule {
  /// Validated CIDR network or host glob.
  pattern: LocalHipStr<'static>,
  /// Whether a matching peer is allowed.
  allow: bool,
}

/// Compiled ACL of one user or role.
///
/// An empty policy allows every key, command, channel and peer, matching the
/// resident role without persisted ACL rows. Once a selector exists, every
/// dimension is evaluated against it, and the selectors are OR-ed together.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AclPolicy {
  selector_li: Vec<AclSelector>,
  host_rule_li: Vec<HostRule>,
}

impl AclPolicy {
  /// Fresh restrictive policy with one root selector that denies every
  /// untouched dimension and allows every database.
  #[must_use]
  pub(crate) fn restrictive() -> Self {
    Self {
      selector_li: vec![AclSelector::restrictive()],
      host_rule_li: Vec::new(),
    }
  }

  /// Peer-host rules formatted in ACL notation.
  #[must_use]
  pub(crate) fn host_clause_li(&self) -> Vec<String> {
    self
      .host_rule_li
      .iter()
      .map(|rule| {
        let mut pattern = String::from(if rule.allow { "host:" } else { "!host:" });
        pattern.push_str(rule.pattern.as_str());
        pattern
      })
      .collect()
  }

  /// Strictly compiles the ACL rows of one persisted user or role record.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] if any persisted rule clause is invalid.
  pub fn try_from_record_li(record_li: &[AclRecord]) -> Result<Self> {
    let mut policy = Self::default();
    for record in record_li {
      policy.apply_record_clause(record.pattern.as_bytes())?;
    }
    Ok(policy)
  }

  /// Applies one textual ACL clause.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an empty, control-byte or unknown clause.
  pub fn apply_clause(&mut self, raw: &[u8]) -> Result<()> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL clause"));
    }
    if raw.iter().any(u8::is_ascii_control) {
      return Err(Error::Protocol("ACL clause contains a control byte"));
    }
    if raw.eq_ignore_ascii_case(b"reset") {
      *self = Self::default();
      return Ok(());
    }
    if let Some(rest) = strip_ascii_prefix_ignore_case(raw, b"!host:") {
      return self.push_host(rest, false);
    }
    if let Some(rest) = strip_ascii_prefix_ignore_case(raw, b"host:") {
      return self.push_host(rest, true);
    }
    if raw.first() == Some(&b'(') && raw.last() == Some(&b')') {
      let inner = raw.get(1..raw.len().saturating_sub(1)).unwrap_or(&[]);
      return self.push_selector_clause_text(inner);
    }
    if raw.eq_ignore_ascii_case(b"clearselectors") {
      self
        .selector_li
        .truncate(1_usize.min(self.selector_li.len()));
      return Ok(());
    }
    self.ensure_root().apply_clause(raw)
  }

  /// Applies one space-separated selector clause text.
  ///
  /// A parenthesized text stays intact; any other text is split into individual
  /// clauses before they reach the root selector.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an invalid clause.
  pub(crate) fn apply_clause_text(&mut self, raw: &[u8]) -> Result<()> {
    if raw.first() == Some(&b'(') {
      return self.apply_clause(raw);
    }
    for clause in raw.split(|byte| byte.is_ascii_whitespace()) {
      if !clause.is_empty() {
        self.apply_clause(clause)?;
      }
    }
    Ok(())
  }

  /// Applies one persisted ACL row.
  ///
  /// A parenthesized row restores one extra selector; every other row updates
  /// the root selector.
  fn apply_record_clause(&mut self, raw: &[u8]) -> Result<()> {
    if raw.first() == Some(&b'(') && raw.last() == Some(&b')') {
      let inner = raw.get(1..raw.len().saturating_sub(1)).unwrap_or(&[]);
      return self.push_selector_clause_text(inner);
    }
    self.apply_clause(raw)
  }

  /// Appends one parenthesized selector built from whitespace-separated clauses.
  fn push_selector_clause_text(&mut self, inner: &[u8]) -> Result<()> {
    let mut selector = AclSelector::restrictive();
    for clause in inner.split(|byte| byte.is_ascii_whitespace()) {
      if clause.is_empty() {
        continue;
      }
      selector.apply_clause(clause)?;
    }
    self.selector_li.push(selector);
    Ok(())
  }

  /// Selectors of this policy in evaluation order.
  #[inline]
  #[must_use]
  pub(crate) fn selector_li(&self) -> &[AclSelector] {
    &self.selector_li
  }

  /// Appends every selector of one granted role after the user selectors.
  pub(crate) fn merge_role(&mut self, role: &Self) {
    self.selector_li.extend(role.selector_li.iter().cloned());
  }

  /// Whether `key` is reachable with both read and write permission.
  #[must_use]
  pub fn allows_key(&self, key: &[u8]) -> bool {
    self.allows_key_access(key, PERM_ALL)
  }

  /// Whether `key` is reachable with the requested permission bits.
  #[must_use]
  pub(crate) fn allows_key_access(&self, key: &[u8], required: u8) -> bool {
    self.selector_li.is_empty()
      || self
        .selector_li
        .iter()
        .any(|selector| selector.allows_key_access(key, required))
  }

  /// Whether every key is reachable with the requested permission bits.
  #[must_use]
  pub(crate) fn allows_all_keys(&self, required: u8) -> bool {
    self.selector_li.is_empty()
      || self
        .selector_li
        .iter()
        .any(|selector| selector.allows_all_keys(required))
  }

  /// Whether `name` is runnable under this policy.
  #[must_use]
  pub fn allows_command(&self, name: &[u8]) -> bool {
    self.allows_command_sub(name, None)
  }

  /// Whether one command invocation is runnable under this policy.
  #[must_use]
  pub fn allows_command_sub(&self, name: &[u8], sub: Option<&[u8]>) -> bool {
    self.allows_command_invocation(name, sub, None)
  }

  /// Whether one command invocation with first argument `first_arg` is runnable.
  #[must_use]
  pub(crate) fn allows_command_invocation(
    &self,
    name: &[u8],
    sub: Option<&[u8]>,
    first_arg: Option<&[u8]>,
  ) -> bool {
    if self.selector_li.is_empty() {
      return true;
    }
    let category_li = super::category::command_category_li(name, sub);
    self
      .selector_li
      .iter()
      .any(|selector| selector.allows_command(name, sub, category_li, first_arg))
  }

  /// Whether a peer address is reachable under this policy.
  #[must_use]
  pub fn allows_host(&self, host: Option<&str>) -> bool {
    if self.host_rule_li.is_empty() {
      return true;
    }
    let Some(host) = host else {
      return false;
    };
    let host = canonical_host(host);
    let mut allow = false;
    let mut matched = false;
    let mut has_allow = false;
    for rule in &self.host_rule_li {
      has_allow |= rule.allow;
      if host_match(rule.pattern.as_str(), &host) {
        matched = true;
        allow = rule.allow;
      }
    }
    if matched { allow } else { !has_allow }
  }

  /// Whether logical database `db_id` is reachable under this policy.
  #[must_use]
  pub fn allows_db(&self, db_id: u64) -> bool {
    self.selector_li.is_empty()
      || self
        .selector_li
        .iter()
        .any(|selector| selector.allows_db(db_id))
  }

  /// Whether every logical database is reachable under this policy.
  #[must_use]
  pub fn allows_all_dbs(&self) -> bool {
    self.selector_li.is_empty() || self.selector_li.iter().any(AclSelector::allows_all_dbs)
  }

  /// Whether Pub/Sub `channel` is reachable under this policy.
  #[must_use]
  pub fn allows_channel(&self, channel: &[u8]) -> bool {
    self.allows_channel_pattern(channel, false)
  }

  /// Whether `channel` is reachable, matching patterns literally.
  #[must_use]
  pub(crate) fn allows_channel_pattern(&self, channel: &[u8], is_pattern: bool) -> bool {
    self.selector_li.is_empty()
      || self
        .selector_li
        .iter()
        .any(|selector| selector.allows_channel(channel, is_pattern))
  }

  /// Whether the policy restricts any dimension.
  #[must_use]
  pub fn is_unrestricted(&self) -> bool {
    self.host_rule_li.is_empty()
      && (self.selector_li.is_empty() || self.selector_li.iter().any(AclSelector::is_unrestricted))
  }

  /// Root selector, when one was ever created.
  #[must_use]
  pub(crate) fn root(&self) -> Option<&AclSelector> {
    self.selector_li.first()
  }

  /// Channel pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn channel_pattern_li(&self) -> Vec<String> {
    self
      .root()
      .map_or_else(|| vec![String::from("&*")], AclSelector::channel_pattern_li)
  }

  /// Key pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn key_pattern_li(&self) -> Vec<String> {
    self
      .root()
      .map_or_else(|| vec![String::from("~*")], AclSelector::key_pattern_li)
  }

  /// Command and category rules formatted as one space-separated ACL clause string.
  #[must_use]
  pub(crate) fn command_rule_str(&self) -> String {
    self
      .root()
      .map_or_else(|| String::from("+@all"), AclSelector::command_rule_str)
  }

  /// Database clause of the root selector.
  #[must_use]
  pub(crate) fn db_clause(&self) -> Option<String> {
    self.root().and_then(AclSelector::db_clause)
  }

  /// Extra selectors in parenthesized ACL notation.
  #[must_use]
  pub(crate) fn extra_selector_text_li(&self) -> Vec<String> {
    self
      .selector_li
      .iter()
      .skip(1)
      .map(AclSelector::render)
      .collect()
  }

  /// Structured descriptions of the extra selectors, root excluded.
  #[must_use]
  pub(crate) fn extra_selector_field_li(&self) -> Vec<[String; 4]> {
    self
      .selector_li
      .iter()
      .skip(1)
      .map(|selector| {
        [
          selector.command_rule_str(),
          selector.key_pattern_li().join(" "),
          selector.channel_pattern_li().join(" "),
          selector
            .db_clause()
            .unwrap_or_else(|| String::from("alldbs")),
        ]
      })
      .collect()
  }

  /// Renders the `ACL LIST` line of one role.
  #[must_use]
  pub(crate) fn render_role(&self, name: &str) -> String {
    let mut text = String::from("role ");
    text.push_str(name);
    if let Some(root) = self.root() {
      text.push(' ');
      text.push_str(&root.render());
      for selector in self.selector_li.iter().skip(1) {
        text.push_str(" (");
        text.push_str(&selector.render());
        text.push(')');
      }
    } else {
      text.push_str(" resetkeys resetchannels -@all");
    }
    text
  }

  /// Renders the `ACL LIST` line of one user without passwords and roles.
  #[must_use]
  pub fn render(&self, name: &str, enabled: bool) -> String {
    self.render_user(name, enabled, false, &[], &[])
  }

  /// Renders the `ACL LIST` line of one user.
  #[must_use]
  pub(crate) fn render_user(
    &self,
    name: &str,
    enabled: bool,
    nopass: bool,
    verifier_li: &[AuthCredential],
    role_name_li: &[LocalHipStr<'static>],
  ) -> String {
    let mut text = String::from("user ");
    text.push_str(name);
    text.push_str(if enabled { " on" } else { " off" });
    if nopass {
      text.push_str(" nopass");
    }
    for verifier in verifier_li {
      if let AuthCredential::ValkeySha256(digest) = verifier {
        text.push_str(" #");
        text.push_str(&hex_lower(digest));
      }
    }
    if let Some(root) = self.root() {
      text.push(' ');
      text.push_str(&root.render());
      for selector in self.selector_li.iter().skip(1) {
        text.push_str(" (");
        text.push_str(&selector.render());
        text.push(')');
      }
    } else {
      text.push_str(" ~* &* +@all");
    }
    if !role_name_li.is_empty() {
      let mut sep = " role=";
      for role in role_name_li {
        text.push_str(sep);
        text.push_str(role.as_str());
        sep = ",";
      }
    }
    for rule in &self.host_rule_li {
      text.push(' ');
      text.push_str(if rule.allow { "host:" } else { "!host:" });
      text.push_str(rule.pattern.as_str());
    }
    text
  }

  /// Encodes this policy as `<prefix>_sys` ACL rows.
  #[must_use]
  pub fn record_li(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    credential: &AuthCredential,
  ) -> Vec<AclRecord> {
    let mut record_li = Vec::new();
    for (idx, selector) in self.selector_li.iter().enumerate() {
      if idx == 0 {
        for clause in selector.record_clause_li() {
          let flag = flag_for_clause(&clause) | ACL_FLAG_ALLOW;
          record_li.push(acl_record(tenant_id, role_id, clause, flag, credential));
        }
      } else {
        record_li.push(acl_record(
          tenant_id,
          role_id,
          format!("({})", selector.record_clause_li().join(" ")),
          ACL_FLAG_ALLOW,
          credential,
        ));
      }
    }
    for rule in &self.host_rule_li {
      let mut pattern = String::from(if rule.allow { "host:" } else { "!host:" });
      pattern.push_str(rule.pattern.as_str());
      record_li.push(acl_record(
        tenant_id,
        role_id,
        pattern,
        ACL_FLAG_HOST | flag_allow(rule.allow),
        credential,
      ));
    }
    record_li
  }

  fn ensure_root(&mut self) -> &mut AclSelector {
    if self.selector_li.is_empty() {
      self.selector_li.push(AclSelector::root());
    }
    // The vector is non-empty after the push above.
    &mut self.selector_li[0]
  }

  fn push_host(&mut self, pattern: &[u8], allow: bool) -> Result<()> {
    validate_host_pattern(pattern)?;
    self.host_rule_li.push(HostRule {
      pattern: LocalHipStr::from(String::from_utf8_lossy(pattern).into_owned()),
      allow,
    });
    Ok(())
  }
}

/// Builds one persisted ACL row.
fn acl_record(
  tenant_id: TenantId,
  role_id: RoleId,
  pattern: String,
  flag: u64,
  credential: &AuthCredential,
) -> AclRecord {
  AclRecord {
    tenant_id,
    engine: EngineKind::Valkey,
    role_id,
    pattern: LocalHipStr::from(pattern),
    flag,
    credential: credential.clone(),
  }
}

/// Flag bits of an allowing or denying clause.
const fn flag_allow(allow: bool) -> u64 {
  if allow { ACL_FLAG_ALLOW } else { 0 }
}

/// Lower-case hexadecimal rendering of a SHA-256 verifier.
pub(crate) fn hex_lower(digest: &[u8]) -> String {
  use core::fmt::Write;
  let mut out = String::with_capacity(digest.len() * 2);
  for byte in digest {
    let _ = write!(out, "{byte:02x}");
  }
  out
}

/// Strips a leading ASCII prefix case-insensitively.
fn strip_ascii_prefix_ignore_case<'a>(raw: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
  let head = raw.get(..prefix.len())?;
  if head.eq_ignore_ascii_case(prefix) {
    Some(raw.get(prefix.len()..).unwrap_or(&[]))
  } else {
    None
  }
}

/// Flag bits implied by one rendered ACL clause.
fn flag_for_clause(clause: &str) -> u64 {
  if clause.starts_with('~')
    || clause.starts_with('%')
    || clause == "allkeys"
    || clause == "resetkeys"
  {
    ACL_FLAG_KEY
  } else if clause.starts_with("host:") || clause.starts_with("!host:") {
    ACL_FLAG_HOST
  } else if clause.starts_with('&') || clause == "allchannels" || clause == "resetchannels" {
    ACL_FLAG_CHANNEL
  } else if clause.starts_with("db=") || clause == "alldbs" || clause == "resetdbs" {
    ACL_FLAG_DB
  } else if clause.starts_with("+@") || clause.starts_with("-@") {
    ACL_FLAG_CATEGORY
  } else {
    ACL_FLAG_COMMAND
  }
}
