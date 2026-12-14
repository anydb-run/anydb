//! Shared validation and key projection of an inbound CDC batch.
//!
//! Every engine front end used to re-check the same ordering, operation and
//! watermark invariants before applying a batch. This module is the single
//! entry point: [`validate_inbound_batch`] rejects a malformed batch,
//! [`validate_inbound_group`] rejects DDL that escapes its own commit group,
//! and [`to_kv_mutation_li`] projects a validated batch onto owned key/value
//! mutations.

use anydb_base::Tso;
use anydb_engine_spi::{ChangeOp, DdlStatement};

use crate::{CdcChangeBatch, Error, Result};

/// One validated key/value mutation projected from a CDC change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcMutation {
  /// Logical key without the API v2 keyspace prefix.
  pub key: Vec<u8>,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
  /// Commit timestamp of the mutation.
  pub commit_ts: Tso,
}

/// Member of one inbound commit group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboundChange<'a> {
  /// Row mutation committed at this position.
  Row {
    /// Commit timestamp of the mutation.
    commit_ts: Tso,
  },
  /// DDL statement carried by the group.
  Ddl(DdlStatement<'a>),
}

/// One inbound commit group sharing a tenant, database and watermark.
///
/// A DDL statement is transactional in the source engine, so it must occupy a
/// commit group of its own: no row mutation may share its commit position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundGroup<'a> {
  /// Tenant owning the target keyspace.
  pub tenant_id: u64,
  /// Database owning the target keyspace.
  pub db_id: u64,
  /// Watermark up to which every committed transaction is present.
  pub resolved_ts: Tso,
  /// Ordered members of this group.
  pub change_li: &'a [InboundChange<'a>],
}

/// Rejects a group whose DDL violates the shared inbound invariants.
///
/// A DDL statement must carry non-empty text, stay inside the group's tenant
/// and database, commit at or below the watermark, and never share its commit
/// position with a row mutation. The check stays engine-agnostic: it never
/// parses or executes the statement text.
///
/// # Errors
///
/// Returns the first broken DDL invariant.
pub fn validate_inbound_group(group: &InboundGroup<'_>) -> Result<()> {
  let resolved = group.resolved_ts.get();
  for change in group.change_li {
    let InboundChange::Ddl(ddl) = change else {
      continue;
    };
    if ddl.sql.trim().is_empty() {
      return Err(Error::InboundEmptyDdl);
    }
    if ddl.tenant_id != group.tenant_id || ddl.db_id != group.db_id {
      return Err(Error::InboundDdlScopeMismatch {
        tenant_id: ddl.tenant_id,
        db_id: ddl.db_id,
      });
    }
    if ddl.commit_scn > resolved {
      return Err(Error::InboundDdlCommitAboveResolved {
        commit: ddl.commit_scn,
        resolved,
      });
    }
    let shares_commit = group.change_li.iter().any(|other| {
      matches!(other, InboundChange::Row { commit_ts } if commit_ts.get() == ddl.commit_scn)
    });
    if shares_commit {
      return Err(Error::InboundDdlMixedWithRows {
        commit: ddl.commit_scn,
      });
    }
  }
  Ok(())
}

/// Rejects a batch that no consumer may apply.
///
/// A batch must be ordered by `(commit_ts, start_ts)`, every change must carry
/// a key, start at or before its commit, commit at or below the batch
/// watermark, and pair a put with an after-image while a delete stays empty.
///
/// # Errors
///
/// Returns an inbound validation failure naming the first broken invariant.
pub fn validate_inbound_batch(batch: &CdcChangeBatch) -> Result<()> {
  let mut previous: Option<(u64, u64)> = None;
  for change in &batch.change_li {
    if change.key.is_empty() {
      return Err(Error::InboundEmptyKey);
    }
    let start = change.start_ts.get();
    let commit = change.commit_ts.get();
    if start > commit {
      return Err(Error::InboundStartAfterCommit { start, commit });
    }
    if commit > batch.resolved_ts.get() {
      return Err(Error::InboundCommitAboveResolved {
        commit,
        resolved: batch.resolved_ts.get(),
      });
    }
    match (change.op, change.value.is_some()) {
      (ChangeOp::Put, false) => return Err(Error::InboundPutWithoutValue),
      (ChangeOp::Delete, true) => return Err(Error::InboundDeleteWithValue),
      (ChangeOp::Put | ChangeOp::Delete, _) => {}
    }
    let current = (commit, start);
    if let Some(previous) = previous
      && current < previous
    {
      return Err(Error::InboundOutOfOrder {
        previous_commit: previous.0,
        previous_start: previous.1,
        commit,
        start,
      });
    }
    previous = Some(current);
  }
  Ok(())
}

/// Validates one inbound batch and projects it onto owned mutations.
///
/// # Errors
///
/// Returns the same failure as [`validate_inbound_batch`]; no projection is
/// produced from a malformed batch.
pub fn to_kv_mutation_li(batch: &CdcChangeBatch) -> Result<Vec<CdcMutation>> {
  validate_inbound_batch(batch)?;
  Ok(
    batch
      .change_li
      .iter()
      .map(|change| CdcMutation {
        key: change.key.clone(),
        value: change.value.clone(),
        commit_ts: change.commit_ts,
      })
      .collect(),
  )
}
