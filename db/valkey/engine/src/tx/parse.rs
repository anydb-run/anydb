//! Pure parsing and validation for transaction commands (`MULTI`, `DISCARD`,
//! `WATCH`, `UNWATCH`, and conditional `EXEC`).

use anydb_valkey_proto::CmdArg;

use crate::{Failure, Result, storage::SYNTAX};

/// Maximum number of condition clauses accepted on one `EXEC` command by default.
pub(super) const DEFAULT_MAX_EXEC_CONDS: usize = 1024;
/// Error returned when `EXEC` carries more condition clauses than configured.
pub(super) const EXEC_COND_LIMIT_ERR: Failure = Failure::Command("ERR too many EXEC conditions");

/// Optional optimistic precondition evaluated atomically inside `EXEC`.
///
/// Mirrors Valkey 9.2.2:
/// `EXEC [(IFEQ (<key> <value>) | IFNE (<key> <value>) | NX <key> | XX <key>)...]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecCond {
  /// Execute only if `key` holds a live string equal to `value`.
  IfEq { key: Vec<u8>, value: Vec<u8> },
  /// Execute only if `key` is absent/expired or holds a live string unequal to `value`.
  IfNe { key: Vec<u8>, value: Vec<u8> },
  /// Execute only if `key` is absent or expired (any type).
  Nx { key: Vec<u8> },
  /// Execute only if `key` exists and is live (any type).
  Xx { key: Vec<u8> },
}

impl ExecCond {
  /// Returns the target logical key bytes checked by this condition.
  #[inline]
  #[must_use]
  pub fn key(&self) -> &[u8] {
    match self {
      Self::IfEq { key, .. } | Self::IfNe { key, .. } | Self::Nx { key } | Self::Xx { key } => key,
    }
  }
}

/// Validates that a zero-argument transaction command (`MULTI`, `DISCARD`, `UNWATCH`)
/// received no trailing arguments.
pub(super) fn validate_no_args(args: &[CmdArg<'_>]) -> Result<()> {
  if args.is_empty() { Ok(()) } else { Err(SYNTAX) }
}

/// Validates that `WATCH` received at least one key argument.
pub(super) fn validate_watch_args(args: &[CmdArg<'_>]) -> Result<()> {
  if args.is_empty() { Err(SYNTAX) } else { Ok(()) }
}

/// Parses optional Valkey 9.2.2 `EXEC` condition clauses up to `max_conds`.
///
/// Clauses may repeat in any combination and are evaluated left-to-right.
pub fn parse_exec_conds(args: &[CmdArg<'_>], max_conds: usize) -> Result<Vec<ExecCond>> {
  if args.is_empty() {
    return Ok(Vec::new());
  }
  let mut conds = Vec::new();
  let mut idx = 0;
  while let Some(opt_arg) = args.get(idx) {
    if conds.len() >= max_conds {
      return Err(EXEC_COND_LIMIT_ERR);
    }
    let opt = opt_arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"IFEQ") {
      let key = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes().to_vec();
      let value = args.get(idx + 2).ok_or(SYNTAX)?.as_bytes().to_vec();
      conds.push(ExecCond::IfEq { key, value });
      idx += 3;
    } else if opt.eq_ignore_ascii_case(b"IFNE") {
      let key = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes().to_vec();
      let value = args.get(idx + 2).ok_or(SYNTAX)?.as_bytes().to_vec();
      conds.push(ExecCond::IfNe { key, value });
      idx += 3;
    } else if opt.eq_ignore_ascii_case(b"NX") {
      let key = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes().to_vec();
      conds.push(ExecCond::Nx { key });
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      let key = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes().to_vec();
      conds.push(ExecCond::Xx { key });
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(conds)
}
