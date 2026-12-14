//! Valkey ACL clauses, selectors, RBAC roles and whole-invocation evaluation.
//!
//! Every permission lives in an [`anydb_tenant::AclRecord`] of the
//! `<prefix>_sys` control plane or in one `SYS_TENANT_ACL_DOC` document. A
//! compiled [`AclPolicy`] answers the hot questions of a session: may the user
//! touch this key, run this command, mention this channel and reach this
//! database.

mod category;
mod command_rule;
mod eval;
mod host;
mod log;
mod pattern_text;
mod policy;
mod selector;

use core::str::from_utf8;

use anydb_base::TenantId;
pub(crate) use anydb_valkey_proto::AclCatFlags;
pub(crate) use category::{
  category_command_li, category_flag, category_name_li, command_category_li, command_has_sub,
};
pub(crate) use eval::{Deny, DenyReason, key_perm};
pub use host::HostMatcher;
pub(crate) use host::canonical_host;
use ihash::{HashMap, HashSet};
pub(crate) use log::{ACL_LOG_MAX_CNT, AclDeny, AclLog};
pub(crate) use policy::hex_lower;
pub use policy::{ACL_FLAG_ALLOW, ACL_FLAG_DB, AclPolicy};
pub(crate) use selector::{AclSelector, PERM_ALL};

use crate::error::{Error, Result};

/// Merges parenthesized selector arguments spread across several clauses.
///
/// A selector definition may arrive either as one argument or as several
/// arguments with an opening `(` and a closing `)`. Nested parentheses, an
/// orphan closing parenthesis and an unbalanced single argument are rejected
/// before any clause is applied.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for any unbalanced parenthesis.
pub(crate) fn merge_selector_argument_li(clause_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
  let mut merged_li = Vec::with_capacity(clause_li.len());
  let mut open: Option<Vec<u8>> = None;
  for clause in clause_li {
    if let Some(mut selector) = open.take() {
      if !parenthesis_free_clause(clause) && clause.contains(&b'(') {
        return Err(Error::Protocol("nested parenthesis in ACL selector"));
      }
      selector.push(b' ');
      selector.extend_from_slice(clause);
      match clause.iter().position(|byte| *byte == b')') {
        Some(idx) if idx + 1 == clause.len() => merged_li.push(selector),
        Some(_) => return Err(Error::Protocol("unbalanced parenthesis in ACL selector")),
        None => open = Some(selector),
      }
      continue;
    }
    if clause.first() == Some(&b'(') {
      let inner = clause.get(1..).unwrap_or(&[]);
      if inner.contains(&b'(') {
        return Err(Error::Protocol("nested parenthesis in ACL selector"));
      }
      match inner.iter().position(|byte| *byte == b')') {
        Some(idx) if idx + 1 == inner.len() => merged_li.push(clause.clone()),
        Some(_) => return Err(Error::Protocol("unbalanced parenthesis in ACL selector")),
        None => open = Some(clause.clone()),
      }
      continue;
    }
    if !parenthesis_free_clause(clause) && !parenthesis_balanced(clause) {
      return Err(Error::Protocol("unbalanced parenthesis in ACL selector"));
    }
    merged_li.push(clause.clone());
  }
  if open.is_some() {
    return Err(Error::Protocol("unmatched parenthesis in ACL selector"));
  }
  Ok(merged_li)
}

/// Whether one clause carries a credential or pattern payload whose
/// parentheses are data rather than selector syntax.
///
/// A password such as `>p@ss(123` and a key glob such as `~foo(bar*` are valid
/// arguments, so their parenthesis bytes must never be treated as unbalanced
/// selector delimiters.
fn parenthesis_free_clause(clause: &[u8]) -> bool {
  matches!(
    clause.first(),
    Some(b'>' | b'<' | b'#' | b'!' | b'~' | b'%' | b'&')
  )
}

/// Whether one standalone argument carries a balanced parenthesis pair.
fn parenthesis_balanced(clause: &[u8]) -> bool {
  let mut depth = 0_i32;
  for byte in clause {
    match byte {
      b'(' => depth += 1,
      b')' => {
        depth -= 1;
        if depth < 0 {
          return false;
        }
      }
      _ => {}
    }
  }
  depth == 0
}

/// Validates one role name and returns its printable form.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for an empty name, a non-printable byte, a comma,
/// a quote or a backslash.
pub(crate) fn role_name_validate(raw: &[u8]) -> Result<&str> {
  if raw.is_empty() {
    return Err(Error::Protocol("ACL role name cannot be empty"));
  }
  for byte in raw {
    if !(0x21..=0x7e).contains(byte) || matches!(byte, b',' | b'"' | b'\'' | b'\\') {
      return Err(Error::Protocol("invalid ACL role name"));
    }
  }
  from_utf8(raw).map_err(|_| Error::Protocol("invalid ACL role name"))
}

/// Latest ACL commit TSO of one `(tenant, user)` pair.
///
/// Local ACL writes and CDC `User`/`Role` rows advance the entry of every
/// affected user, so a parked session can tell whether its credentials may
/// have been revoked even when the compiled command policy did not change.
pub(crate) type AclUserChangeMap = HashMap<(TenantId, Box<str>), u64>;

/// Consolidated ACL invalidation state of one server core.
///
/// The dirty set, the reconnect generation, the per-tenant scan baselines and
/// the per-user commit watermarks all describe the same cache. Keeping them in
/// one cell makes an update observable as a single borrow and removes the six
/// independent `Rc` fragments the listener and CDC handle used to clone.
#[derive(Default)]
pub(crate) struct AclSyncState {
  /// Tenants whose runtime ACL documents changed and need a reload.
  pub(crate) dirty: HashSet<TenantId>,
  /// Generation bumped by every feed reconnect.
  pub(crate) resync_gen: u64,
  /// Last global ACL generation each tenant loaded from the control plane.
  pub(crate) synced_gen: HashMap<TenantId, u64>,
  /// Monotonic ACL snapshot TSO of the last post-reconnect reload per tenant.
  pub(crate) resync_tso: HashMap<TenantId, u64>,
  /// Latest ACL commit TSO of each tenant.
  pub(crate) change_tso: HashMap<TenantId, u64>,
  /// Latest ACL commit TSO of each authenticated user.
  pub(crate) user_change_tso: AclUserChangeMap,
}
/// Advances one shared per-user ACL watermark without moving it backwards.
///
/// Both the listener and the CDC handle own the same `Rc`, so this helper keeps
/// their update rule identical.
pub(crate) fn advance_acl_user_change_tso(
  map: &mut AclUserChangeMap,
  tenant_id: TenantId,
  user_name: &str,
  tso: u64,
) {
  let slot = map.entry((tenant_id, Box::from(user_name))).or_insert(0);
  *slot = (*slot).max(tso);
}
