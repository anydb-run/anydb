//! Valkey ACL clauses, selectors, RBAC roles and whole-invocation evaluation.
//!
//! Every permission lives in an [`anydb_tenant::AclRecord`] of the
//! `<prefix>_sys` control plane or in one `SYS_TENANT_ACL_DOC` document. A
//! compiled [`AclPolicy`] answers the hot questions of a session: may the user
//! touch this key, run this command, mention this channel and reach this
//! database.

mod category;
mod eval;
mod host;
mod log;
mod policy;
mod selector;

use core::str::from_utf8;

pub(crate) use anydb_valkey_proto::AclCatFlags;
pub(crate) use category::{
  category_command_li, category_flag, category_name_li, command_category_li, command_has_sub,
};
pub(crate) use eval::{DenyReason, key_perm};
pub(crate) use host::{canonical_host, key_glob_match};
pub(crate) use log::{ACL_LOG_MAX_CNT, AclLog};
pub(crate) use policy::hex_lower;
pub use policy::{ACL_FLAG_ALLOW, ACL_FLAG_DB, AclPolicy};
pub(crate) use selector::PERM_ALL;

use crate::error::{Error, Result};

/// Merges parenthesized selector arguments spread across several clauses.
///
/// A selector definition may arrive either as one argument or as several
/// arguments with an opening `(` and a closing `)`. An unmatched opening
/// parenthesis is rejected before any clause is applied.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when an opening parenthesis is never closed.
pub(crate) fn merge_selector_argument_li(clause_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
  let mut merged_li = Vec::with_capacity(clause_li.len());
  let mut open: Option<Vec<u8>> = None;
  for clause in clause_li {
    match open.take() {
      Some(mut selector) => {
        selector.push(b' ');
        selector.extend_from_slice(clause);
        if clause.last() == Some(&b')') {
          merged_li.push(selector);
        } else {
          open = Some(selector);
        }
      }
      None => {
        if clause.first() == Some(&b'(') && clause.last() != Some(&b')') {
          open = Some(clause.clone());
        } else {
          merged_li.push(clause.clone());
        }
      }
    }
  }
  if open.is_some() {
    return Err(Error::Protocol("unmatched parenthesis in ACL selector"));
  }
  Ok(merged_li)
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
