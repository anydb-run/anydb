//! Valkey ACL clauses, command categories and host restrictions.
//!
//! Every permission lives in an [`anydb_tenant::AclRecord`] of the
//! `<prefix>_sys` control plane: the record pattern carries the exact Valkey
//! clause (`~prefix:*`, `~!secret:*`, `+@read`, `-@dangerous`, `host:<cidr>`)
//! and [`ACL_FLAG_*`] bits classify it. A compiled [`AclPolicy`] answers the
//! three hot questions of a session: may the user touch this key, run this
//! command and connect from this peer address.

use anydb_base::{AuthCredential, EngineKind, RoleId, TenantId};
use anydb_tenant::AclRecord;
use hipstr::LocalHipStr;

use crate::{
  acl_category::{CommandCategory, command_category_li},
  acl_host::{canonical_host, host_match, key_glob_match},
  error::Error,
};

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

/// One key glob rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyRule {
  /// Wildcard pattern without the leading `~`.
  glob: Vec<u8>,
  /// Whether a matching key is allowed.
  allow: bool,
}

/// One command-category rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CategoryRule {
  /// Category the rule covers.
  category: CommandCategory,
  /// Whether commands in the category are allowed.
  allow: bool,
}

/// One exact command-name rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CommandRule {
  /// Upper-case command name.
  name: Vec<u8>,
  /// Whether the command is allowed.
  allow: bool,
}

/// One peer-host rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HostRule {
  /// CIDR network or glob pattern.
  pattern: LocalHipStr<'static>,
  /// Whether a matching peer is allowed.
  allow: bool,
}

/// Compiled ACL of one user.
///
/// An empty policy allows every key, command and peer, matching the default
/// Valkey user. Once any rule of one dimension exists that dimension defaults
/// to deny, and the last matching rule wins.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AclPolicy {
  key_rule_li: Vec<KeyRule>,
  category_rule_li: Vec<CategoryRule>,
  command_rule_li: Vec<CommandRule>,
  host_rule_li: Vec<HostRule>,
}

impl AclPolicy {
  /// Compiles the ACL rows of one role.
  #[must_use]
  pub fn from_record_li(record_li: &[AclRecord]) -> Self {
    let mut policy = Self::default();
    for record in record_li {
      let _ = policy.apply_clause(record.pattern.as_bytes());
    }
    policy
  }

  /// Applies one textual Valkey ACL clause.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an empty or unknown clause.
  pub fn apply_clause(&mut self, raw: &[u8]) -> Result<(), Error> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL clause"));
    }
    if raw.eq_ignore_ascii_case(b"reset") {
      *self = Self::default();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"allkeys") {
      self.key_rule_li.push(KeyRule {
        glob: vec![b'*'],
        allow: true,
      });
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"allcommands") || raw.eq_ignore_ascii_case(b"+@all") {
      for category in CommandCategory::ALL {
        self.category_rule_li.push(CategoryRule {
          category,
          allow: true,
        });
      }
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"nocommands") || raw.eq_ignore_ascii_case(b"-@all") {
      for category in CommandCategory::ALL {
        self.category_rule_li.push(CategoryRule {
          category,
          allow: false,
        });
      }
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"~!") {
      self.push_key(rest, false);
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"~") {
      self.push_key(rest, true);
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"+@") {
      return self.push_category(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"-@") {
      return self.push_category(rest, false);
    }
    if let Some(rest) = raw.strip_prefix(b"!host:") {
      self.host_rule_li.push(HostRule {
        pattern: LocalHipStr::from(String::from_utf8_lossy(rest).into_owned()),
        allow: false,
      });
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"host:") {
      self.host_rule_li.push(HostRule {
        pattern: LocalHipStr::from(String::from_utf8_lossy(rest).into_owned()),
        allow: true,
      });
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"+") {
      self.push_command(rest, true);
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"-") {
      self.push_command(rest, false);
      return Ok(());
    }
    Err(Error::Protocol("unknown ACL clause"))
  }

  /// Whether `key` is reachable under this policy.
  #[must_use]
  pub fn allows_key(&self, key: &[u8]) -> bool {
    if self.key_rule_li.is_empty() {
      return true;
    }
    let mut allow = false;
    let mut matched = false;
    let mut has_allow = false;
    for rule in &self.key_rule_li {
      has_allow |= rule.allow;
      if key_glob_match(&rule.glob, key) {
        matched = true;
        allow = rule.allow;
      }
    }
    if matched { allow } else { !has_allow }
  }

  /// Whether `name` is runnable under this policy.
  #[must_use]
  pub fn allows_command(&self, name: &[u8]) -> bool {
    let mut command_decision = None;
    for rule in &self.command_rule_li {
      if name.eq_ignore_ascii_case(&rule.name) {
        command_decision = Some(rule.allow);
      }
    }
    if let Some(allow) = command_decision {
      return allow;
    }
    if self.category_rule_li.is_empty() && self.command_rule_li.is_empty() {
      return true;
    }
    let category_li = command_category_li(name);
    let has_allow = self.category_rule_li.iter().any(|rule| rule.allow)
      || self.command_rule_li.iter().any(|rule| rule.allow);
    if category_li.is_empty() {
      return !has_allow && self.category_rule_li.is_empty();
    }
    let mut matched = false;
    let mut allow = false;
    for rule in &self.category_rule_li {
      if category_li.contains(&rule.category) {
        matched = true;
        allow = rule.allow;
      }
    }
    if matched { allow } else { !has_allow }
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

  /// Whether the policy restricts any dimension.
  #[must_use]
  pub fn is_unrestricted(&self) -> bool {
    self.key_rule_li.is_empty()
      && self.category_rule_li.is_empty()
      && self.command_rule_li.is_empty()
      && self.host_rule_li.is_empty()
  }

  /// Renders the `ACL LIST` line of one user.
  #[must_use]
  pub fn render(&self, name: &str, enabled: bool) -> String {
    let mut text = String::from("user ");
    text.push_str(name);
    text.push_str(if enabled { " on" } else { " off" });
    if self.key_rule_li.is_empty() {
      text.push_str(" ~*");
    }
    for rule in &self.key_rule_li {
      text.push(' ');
      text.push_str(if rule.allow { "~" } else { "~!" });
      text.push_str(&String::from_utf8_lossy(&rule.glob));
    }
    if self.category_rule_li.is_empty() && self.command_rule_li.is_empty() {
      text.push_str(" +@all");
    }
    for rule in &self.category_rule_li {
      text.push(' ');
      text.push(if rule.allow { '+' } else { '-' });
      text.push('@');
      text.push_str(rule.category.name());
    }
    for rule in &self.command_rule_li {
      text.push(' ');
      text.push(if rule.allow { '+' } else { '-' });
      text.push_str(&String::from_utf8_lossy(&rule.name));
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
    let mut record_li = Vec::with_capacity(
      self.key_rule_li.len() + self.category_rule_li.len() + self.command_rule_li.len(),
    );
    for rule in &self.key_rule_li {
      let mut pattern = String::from(if rule.allow { "~" } else { "~!" });
      pattern.push_str(&String::from_utf8_lossy(&rule.glob));
      record_li.push(acl_record(
        tenant_id,
        role_id,
        pattern,
        ACL_FLAG_KEY | flag_allow(rule.allow),
        credential,
      ));
    }
    for rule in &self.category_rule_li {
      let mut pattern = String::from(if rule.allow { "+@" } else { "-@" });
      pattern.push_str(rule.category.name());
      record_li.push(acl_record(
        tenant_id,
        role_id,
        pattern,
        ACL_FLAG_CATEGORY | flag_allow(rule.allow),
        credential,
      ));
    }
    for rule in &self.command_rule_li {
      let mut pattern = String::from(if rule.allow { "+" } else { "-" });
      pattern.push_str(&String::from_utf8_lossy(&rule.name));
      record_li.push(acl_record(
        tenant_id,
        role_id,
        pattern,
        ACL_FLAG_COMMAND | flag_allow(rule.allow),
        credential,
      ));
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

  fn push_key(&mut self, glob: &[u8], allow: bool) {
    self.key_rule_li.push(KeyRule {
      glob: glob.to_vec(),
      allow,
    });
  }

  fn push_category(&mut self, raw: &[u8], allow: bool) -> Result<(), Error> {
    let category =
      CommandCategory::from_name(raw).ok_or(Error::Protocol("unknown ACL command category"))?;
    self.category_rule_li.push(CategoryRule { category, allow });
    Ok(())
  }

  fn push_command(&mut self, raw: &[u8], allow: bool) {
    let mut name = raw.to_vec();
    name.make_ascii_uppercase();
    self.command_rule_li.push(CommandRule { name, allow });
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
