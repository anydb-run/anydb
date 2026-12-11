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
use itoa::Buffer as ItoaBuffer;

use crate::{
  acl_category::{CategorySet, CommandCategory, command_category_li},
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
/// Clause bit marking a logical database rule.
pub const ACL_FLAG_DB: u64 = 1 << 5;
/// Clause bit marking a Pub/Sub channel pattern rule.
pub const ACL_FLAG_CHANNEL: u64 = 1 << 6;

/// One key glob rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyRule {
  /// Wildcard pattern without the leading `~`.
  glob: Vec<u8>,
  /// Whether a matching key is allowed.
  allow: bool,
}

/// One command or command-category rule.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CommandTarget {
  /// Every command of one category.
  Category(CommandCategory),
  /// One command name, optionally narrowed to one subcommand.
  Command {
    /// Upper-case command name.
    name: Vec<u8>,
    /// Upper-case subcommand when the rule uses `cmd|sub`.
    sub: Option<Vec<u8>>,
  },
}

/// One command-category or command-name rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CommandRule {
  /// Command surface the rule covers.
  target: CommandTarget,
  /// Whether a matching command is allowed.
  allow: bool,
}

impl CommandRule {
  /// Whether this rule matches one command invocation.
  fn matches(&self, name: &[u8], category_li: CategorySet, sub: Option<&[u8]>) -> bool {
    match &self.target {
      CommandTarget::Category(category) => category_li.contains(*category),
      CommandTarget::Command {
        name: rule_name,
        sub: rule_sub,
      } => {
        if !name.eq_ignore_ascii_case(rule_name) {
          return false;
        }
        match rule_sub {
          None => true,
          Some(rule_sub) => sub.is_some_and(|sub| sub.eq_ignore_ascii_case(rule_sub)),
        }
      }
    }
  }

  /// Whether this rule covers a whole category.
  fn is_category(&self) -> bool {
    matches!(&self.target, CommandTarget::Category(_))
  }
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
  command_rule_li: Vec<CommandRule>,
  host_rule_li: Vec<HostRule>,
  db_rule_li: Option<Vec<u64>>,
  channel_rule_li: Vec<KeyRule>,
  channel_deny_default: bool,
}

impl AclPolicy {
  /// Strictly compiles the ACL rows of one persisted user record.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] if any persisted rule clause is invalid.
  pub fn try_from_record_li(record_li: &[AclRecord]) -> Result<Self, Error> {
    let mut policy = Self::default();
    for record in record_li {
      policy.apply_clause(record.pattern.as_bytes())?;
    }
    Ok(policy)
  }

  /// Applies one textual Valkey ACL clause.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an empty, control-byte or unknown clause.
  pub fn apply_clause(&mut self, raw: &[u8]) -> Result<(), Error> {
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
    if raw.eq_ignore_ascii_case(b"allkeys") {
      self.key_rule_li.push(KeyRule {
        glob: vec![b'*'],
        allow: true,
      });
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"allcommands") || raw.eq_ignore_ascii_case(b"+@all") {
      for category in CommandCategory::ALL {
        self.push_category(category, true);
      }
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"nocommands") || raw.eq_ignore_ascii_case(b"-@all") {
      for category in CommandCategory::ALL {
        self.push_category(category, false);
      }
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"alldbs") || raw.eq_ignore_ascii_case(b"resetdbs") {
      self.db_rule_li = None;
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"allchannels") {
      self.channel_deny_default = false;
      self.channel_rule_li.push(KeyRule {
        glob: vec![b'*'],
        allow: true,
      });
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"resetchannels") {
      self.channel_rule_li.clear();
      self.channel_deny_default = true;
      return Ok(());
    }
    if let Some(rest) = raw.strip_prefix(b"&") {
      return self.push_channel(rest);
    }
    if let Some(rest) = strip_ascii_prefix_ignore_case(raw, b"db=") {
      return self.push_db(rest);
    }
    if let Some(rest) = raw.strip_prefix(b"~!") {
      return self.push_key(rest, false);
    }
    if let Some(rest) = raw.strip_prefix(b"~") {
      return self.push_key(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"+@") {
      return self.push_category_clause(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"-@") {
      return self.push_category_clause(rest, false);
    }
    if let Some(rest) = raw.strip_prefix(b"!host:") {
      return self.push_host(rest, false);
    }
    if let Some(rest) = raw.strip_prefix(b"host:") {
      return self.push_host(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"+") {
      return self.push_command(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"-") {
      return self.push_command(rest, false);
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

  /// Whether this policy grants access to every key.
  ///
  /// The default user and a user whose only key rule is `~*` reach every key;
  /// any narrower allow rule or any deny rule keeps the answer conservative.
  #[must_use]
  pub fn allows_all_keys(&self) -> bool {
    self.key_rule_li.is_empty()
      || self
        .key_rule_li
        .iter()
        .all(|rule| rule.allow && rule.glob.as_slice() == b"*")
  }

  /// Whether `name` is runnable under this policy.
  #[must_use]
  pub fn allows_command(&self, name: &[u8]) -> bool {
    self.allows_command_sub(name, None)
  }

  /// Whether one command invocation is runnable under this policy.
  ///
  /// Command and category rules are evaluated in their declared order, so
  /// `+get -@read` and `-@read +get` reach different verdicts. A `cmd|sub`
  /// rule only matches the invocation carrying that exact subcommand.
  #[must_use]
  pub fn allows_command_sub(&self, name: &[u8], sub: Option<&[u8]>) -> bool {
    if self.command_rule_li.is_empty() {
      return true;
    }
    let category_li = command_category_li(name);
    let mut decision = None;
    let mut has_allow = false;
    let mut has_category = false;
    for rule in &self.command_rule_li {
      has_allow |= rule.allow;
      has_category |= rule.is_category();
      if rule.matches(name, category_li, sub) {
        decision = Some(rule.allow);
      }
    }
    if let Some(allow) = decision {
      return allow;
    }
    if category_li.is_empty() && has_category {
      return false;
    }
    !has_allow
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
    match &self.db_rule_li {
      None => true,
      Some(db_li) => db_li.binary_search(&db_id).is_ok(),
    }
  }

  /// Restricted database list, or `None` when all databases are allowed.
  #[must_use]
  pub fn db_li(&self) -> Option<&[u64]> {
    self.db_rule_li.as_deref()
  }

  /// Whether every logical database is reachable under this policy.
  ///
  /// Cross-database commands such as `FLUSHALL` require this stricter check
  /// instead of [`Self::allows_db`] for the currently selected database.
  #[must_use]
  pub fn allows_all_dbs(&self) -> bool {
    self.db_rule_li.is_none()
  }

  /// Whether Pub/Sub `channel` is reachable under this policy.
  #[must_use]
  pub fn allows_channel(&self, channel: &[u8]) -> bool {
    if self.channel_rule_li.is_empty() {
      return !self.channel_deny_default;
    }
    let mut allow = false;
    let mut matched = false;
    for rule in &self.channel_rule_li {
      if key_glob_match(&rule.glob, channel) {
        matched = true;
        allow = rule.allow;
      }
    }
    matched && allow
  }

  /// Whether the policy restricts any dimension.
  #[must_use]
  pub fn is_unrestricted(&self) -> bool {
    self.key_rule_li.is_empty()
      && self.command_rule_li.is_empty()
      && self.host_rule_li.is_empty()
      && self.db_rule_li.is_none()
      && self.channel_rule_li.is_empty()
      && !self.channel_deny_default
  }

  /// Channel pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn channel_pattern_li(&self) -> Vec<String> {
    if self.channel_rule_li.is_empty() {
      return if self.channel_deny_default {
        Vec::new()
      } else {
        vec![String::from("&*")]
      };
    }
    self
      .channel_rule_li
      .iter()
      .map(|rule| {
        let mut pattern = String::from("&");
        pattern.push_str(&String::from_utf8_lossy(&rule.glob));
        pattern
      })
      .collect()
  }

  /// Key pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn key_pattern_li(&self) -> Vec<String> {
    if self.key_rule_li.is_empty() {
      return vec![String::from("~*")];
    }
    self
      .key_rule_li
      .iter()
      .map(|rule| {
        let mut pattern = String::from(if rule.allow { "~" } else { "~!" });
        pattern.push_str(&String::from_utf8_lossy(&rule.glob));
        pattern
      })
      .collect()
  }

  /// Command and category rules formatted as one space-separated ACL clause string.
  #[must_use]
  pub(crate) fn command_rules_str(&self) -> String {
    if self.command_rule_li.is_empty() {
      return String::from("+@all");
    }
    let mut text = String::new();
    for (idx, rule) in self.command_rule_li.iter().enumerate() {
      if idx > 0 {
        text.push(' ');
      }
      text.push(if rule.allow { '+' } else { '-' });
      match &rule.target {
        CommandTarget::Category(category) => {
          text.push('@');
          text.push_str(category.name());
        }
        CommandTarget::Command { name, sub } => {
          text.push_str(&String::from_utf8_lossy(name));
          if let Some(sub) = sub {
            text.push('|');
            text.push_str(&String::from_utf8_lossy(sub));
          }
        }
      }
    }
    text
  }

  /// Renders the `ACL LIST` line of one user.
  #[must_use]
  pub fn render(&self, name: &str, enabled: bool) -> String {
    let mut text = String::from("user ");
    text.push_str(name);
    text.push_str(if enabled { " on" } else { " off" });
    for pattern in self.key_pattern_li() {
      text.push(' ');
      text.push_str(&pattern);
    }
    if self.channel_rule_li.is_empty() {
      text.push_str(if self.channel_deny_default {
        " resetchannels"
      } else {
        " &*"
      });
    } else {
      for pattern in self.channel_pattern_li() {
        text.push(' ');
        text.push_str(&pattern);
      }
    }
    text.push(' ');
    text.push_str(&self.command_rules_str());
    for rule in &self.host_rule_li {
      text.push(' ');
      text.push_str(if rule.allow { "host:" } else { "!host:" });
      text.push_str(rule.pattern.as_str());
    }
    if let Some(db_clause) = self.format_db_clause() {
      text.push(' ');
      text.push_str(&db_clause);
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
    let channel_cnt = if self.channel_rule_li.is_empty() {
      usize::from(self.channel_deny_default)
    } else {
      self.channel_rule_li.len()
    };
    let mut record_li = Vec::with_capacity(
      self.key_rule_li.len()
        + self.command_rule_li.len()
        + self.host_rule_li.len()
        + usize::from(self.db_rule_li.is_some())
        + channel_cnt,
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
    for rule in &self.command_rule_li {
      let mut pattern = String::new();
      pattern.push(if rule.allow { '+' } else { '-' });
      match &rule.target {
        CommandTarget::Category(category) => {
          pattern.push('@');
          pattern.push_str(category.name());
          record_li.push(acl_record(
            tenant_id,
            role_id,
            pattern,
            ACL_FLAG_CATEGORY | flag_allow(rule.allow),
            credential,
          ));
        }
        CommandTarget::Command { name, sub } => {
          pattern.push_str(&String::from_utf8_lossy(name));
          if let Some(sub) = sub {
            pattern.push('|');
            pattern.push_str(&String::from_utf8_lossy(sub));
          }
          record_li.push(acl_record(
            tenant_id,
            role_id,
            pattern,
            ACL_FLAG_COMMAND | flag_allow(rule.allow),
            credential,
          ));
        }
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
    if let Some(db_clause) = self.format_db_clause() {
      record_li.push(acl_record(
        tenant_id,
        role_id,
        db_clause,
        ACL_FLAG_DB | ACL_FLAG_ALLOW,
        credential,
      ));
    }
    if self.channel_rule_li.is_empty() && self.channel_deny_default {
      record_li.push(acl_record(
        tenant_id,
        role_id,
        String::from("resetchannels"),
        ACL_FLAG_CHANNEL,
        credential,
      ));
    } else {
      for rule in &self.channel_rule_li {
        let mut pattern = String::from("&");
        pattern.push_str(&String::from_utf8_lossy(&rule.glob));
        record_li.push(acl_record(
          tenant_id,
          role_id,
          pattern,
          ACL_FLAG_CHANNEL | ACL_FLAG_ALLOW,
          credential,
        ));
      }
    }
    record_li
  }

  fn format_db_clause(&self) -> Option<String> {
    let db_li = self.db_rule_li.as_ref()?;
    let mut out = String::from("db=");
    let mut buf = ItoaBuffer::new();
    for (idx, db) in db_li.iter().enumerate() {
      if idx > 0 {
        out.push(',');
      }
      out.push_str(buf.format(*db));
    }
    Some(out)
  }

  fn push_db(&mut self, raw: &[u8]) -> Result<(), Error> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL db pattern"));
    }
    let mut parsed_li = Vec::new();
    for part in raw.split(|byte| *byte == b',') {
      let db = parse_db_id(part)?;
      parsed_li.push(db);
    }
    let target = self.db_rule_li.get_or_insert_with(Vec::new);
    target.extend(parsed_li);
    target.sort_unstable();
    target.dedup();
    Ok(())
  }

  fn push_key(&mut self, glob: &[u8], allow: bool) -> Result<(), Error> {
    if glob.is_empty() {
      return Err(Error::Protocol("empty ACL key pattern"));
    }
    self.key_rule_li.push(KeyRule {
      glob: glob.to_vec(),
      allow,
    });
    Ok(())
  }

  fn push_channel(&mut self, glob: &[u8]) -> Result<(), Error> {
    if glob.is_empty() {
      return Err(Error::Protocol("empty ACL channel pattern"));
    }
    self.channel_deny_default = false;
    self.channel_rule_li.push(KeyRule {
      glob: glob.to_vec(),
      allow: true,
    });
    Ok(())
  }

  fn push_category_clause(&mut self, raw: &[u8], allow: bool) -> Result<(), Error> {
    let category =
      CommandCategory::from_name(raw).ok_or(Error::Protocol("unknown ACL command category"))?;
    self.push_category(category, allow);
    Ok(())
  }

  fn push_category(&mut self, category: CommandCategory, allow: bool) {
    self.command_rule_li.push(CommandRule {
      target: CommandTarget::Category(category),
      allow,
    });
  }

  fn push_host(&mut self, pattern: &[u8], allow: bool) -> Result<(), Error> {
    if pattern.is_empty() {
      return Err(Error::Protocol("empty ACL host pattern"));
    }
    self.host_rule_li.push(HostRule {
      pattern: LocalHipStr::from(String::from_utf8_lossy(pattern).into_owned()),
      allow,
    });
    Ok(())
  }

  fn push_command(&mut self, raw: &[u8], allow: bool) -> Result<(), Error> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL command pattern"));
    }
    let (name, sub) = match raw.iter().position(|byte| *byte == b'|') {
      Some(idx) => {
        let name = raw.get(..idx).unwrap_or(&[]);
        let sub = raw.get(idx + 1..).unwrap_or(&[]);
        if name.is_empty() || sub.is_empty() || sub.contains(&b'|') {
          return Err(Error::Protocol("invalid ACL command pattern"));
        }
        (name, Some(sub))
      }
      None => (raw, None),
    };
    let mut name = name.to_vec();
    name.make_ascii_uppercase();
    let sub = sub.map(|sub| {
      let mut out = sub.to_vec();
      out.make_ascii_uppercase();
      out
    });
    self.command_rule_li.push(CommandRule {
      target: CommandTarget::Command { name, sub },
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

/// Strips a leading ASCII prefix case-insensitively.
fn strip_ascii_prefix_ignore_case<'a>(raw: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
  let head = raw.get(..prefix.len())?;
  if head.eq_ignore_ascii_case(prefix) {
    Some(raw.get(prefix.len()..).unwrap_or(&[]))
  } else {
    None
  }
}

/// Parses one strict decimal logical database identifier.
fn parse_db_id(raw: &[u8]) -> Result<u64, Error> {
  if raw.is_empty() {
    return Err(Error::Protocol("invalid ACL db pattern"));
  }
  let mut value = 0_u64;
  for byte in raw {
    if !byte.is_ascii_digit() {
      return Err(Error::Protocol("invalid ACL db pattern"));
    }
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))
      .ok_or(Error::Protocol("ACL db id out of range"))?;
  }
  Ok(value)
}
