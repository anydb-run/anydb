//! Bounded ACL denial log shared by the `ACL LOG` subcommand.

use anydb_base::now_ms;

use super::eval::DenyReason;

/// Maximum retained denial entries, matching the upstream ring bound.
pub(crate) const ACL_LOG_MAX_CNT: usize = 128;

/// One aggregated ACL denial entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AclLogEntry {
  /// Strictly increasing entry identifier.
  pub(crate) entry_id: u64,
  /// Number of identical denials aggregated into this entry.
  pub(crate) count: u64,
  /// Denied dimension.
  pub(crate) reason: DenyReason,
  /// Invocation context: `toplevel`, `multi`, `lua` or `script`.
  pub(crate) context: &'static str,
  /// Command or key that was denied.
  pub(crate) object: Vec<u8>,
  /// Authenticated user name, or `default` before login.
  pub(crate) username: String,
  /// Time of the most recent identical denial.
  pub(crate) last_ms: u64,
  /// Time the entry was first recorded.
  pub(crate) created_ms: u64,
  /// Wire client identifier of the denying session.
  pub(crate) client_id: u64,
}

/// Bounded denial ring.
#[derive(Debug, Default)]
pub(crate) struct AclLog {
  entry_li: Vec<AclLogEntry>,
  next_id: u64,
}

impl AclLog {
  /// Records one denial, aggregating an identical recent entry.
  pub(crate) fn record(
    &mut self,
    reason: DenyReason,
    context: &'static str,
    object: &[u8],
    username: &str,
    client_id: u64,
  ) {
    let now = now_ms();
    let matched = self.entry_li.iter().position(|entry| {
      entry.reason == reason
        && entry.context == context
        && entry.object == object
        && entry.username == username
    });
    if let Some(idx) = matched {
      // An aggregated hit is the most recent event, so it moves to the head
      // exactly like a fresh entry and the log stays newest-first.
      let mut entry = self.entry_li.remove(idx);
      entry.count = entry.count.saturating_add(1);
      entry.last_ms = now;
      entry.client_id = client_id;
      self.entry_li.insert(0, entry);
      return;
    }
    self.next_id = self.next_id.saturating_add(1);
    self.entry_li.insert(
      0,
      AclLogEntry {
        entry_id: self.next_id,
        count: 1,
        reason,
        context,
        object: object.to_vec(),
        username: username.to_owned(),
        last_ms: now,
        created_ms: now,
        client_id,
      },
    );
    self.entry_li.truncate(ACL_LOG_MAX_CNT);
  }

  /// Drops every retained entry.
  pub(crate) fn reset(&mut self) {
    self.entry_li.clear();
  }

  /// Entries newest first, limited to `count`.
  pub(crate) fn entry_li(&self, count: usize) -> impl Iterator<Item = &AclLogEntry> {
    self.entry_li.iter().take(count)
  }
}
