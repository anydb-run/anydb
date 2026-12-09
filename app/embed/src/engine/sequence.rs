//! Distributed sequence allocation and evicted-catalog fallback.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{DatabaseId, SchemaId, TenantId, TimeoutBudget, now_ms};
use anydb_catalog::Catalog;
use anydb_exec::AutoIdCache;
use anydb_kv::KvBackend;
use anydb_sysview::{SequenceState, SetvalRequest};

use super::{SequenceEntry, TenantCatalog, auto_id_key_for_column};
use crate::{
  catalog_store,
  error::{Error, Result},
};

/// Namespace and identifier of one sequence lookup.
#[derive(Clone, Copy)]
struct SequenceTarget<'a> {
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  name: &'a str,
}

/// Balances [`SequenceState::begin_eval`] and [`SequenceState::finish_eval`]
/// around one retryable routine, including early error returns.
///
/// While the guard is alive, values already handed out by `nextval` enter the
/// replay buffer, so rerunning the routine after a cooperative refill observes
/// the same values instead of consuming fresh ones.
pub(crate) struct SequenceEvalGuard {
  sequence: Rc<RefCell<SequenceState>>,
}

impl SequenceEvalGuard {
  /// Marks the start of one retryable routine evaluation.
  pub(crate) fn new(sequence: Rc<RefCell<SequenceState>>) -> Self {
    sequence.borrow_mut().begin_eval();
    Self { sequence }
  }
}

impl Drop for SequenceEvalGuard {
  fn drop(&mut self) {
    self.sequence.borrow_mut().finish_eval();
  }
}

/// Shared handles used to allocate one sequence value.
///
/// The struct owns only `Rc` clones so a system-function host can reserve a
/// value from an async callback without borrowing the whole engine.
#[derive(Clone)]
pub(crate) struct SequenceRuntime {
  auto_id: Rc<AutoIdCache>,
  catalog: Rc<Catalog<KvBackend>>,
  dir: Rc<RefCell<TenantCatalog>>,
  sequence: Rc<RefCell<SequenceState>>,
  /// Core-level sequence telemetry mirror updated alongside per-session state.
  core_sequence: Option<Rc<RefCell<SequenceState>>>,
}

impl SequenceRuntime {
  /// Builds a runtime over the sequence and catalog handles of one engine core.
  pub(crate) fn new(
    auto_id: Rc<AutoIdCache>,
    catalog: Rc<Catalog<KvBackend>>,
    dir: Rc<RefCell<TenantCatalog>>,
    sequence: Rc<RefCell<SequenceState>>,
  ) -> Self {
    Self {
      auto_id,
      catalog,
      dir,
      sequence,
      core_sequence: None,
    }
  }

  /// Attaches the core-wide sequence map to mirror `last_val` telemetry on allocation/setval.
  pub(crate) fn with_core_sequence(mut self, core_sequence: Rc<RefCell<SequenceState>>) -> Self {
    self.core_sequence = Some(core_sequence);
    self
  }

  /// Resolves the distributed key of one sequence.
  ///
  /// A sequence owned by a `SERIAL`/identity column shares the DML column key,
  /// so explicit `nextval` and implicit allocation never collide. A standalone
  /// sequence uses `(table_id = 0, col_id = pg_oid)`.
  pub(crate) fn auto_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: u32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    let owner = {
      let dir = self.dir.borrow();
      dir.table_li(tenant_id, db_id).find_map(|(_, embed)| {
        if embed.meta.schema_id != schema_id {
          return None;
        }
        let col_id = embed.identity_col?;
        let col = embed.meta.column(col_id)?;
        let expected = format!("{}_{}_seq", embed.meta.name.as_str(), col.name.as_str());
        expected
          .eq_ignore_ascii_case(name)
          .then(|| (embed.meta.clone(), col_id))
      })
    };
    match owner {
      Some((table, col_id)) => auto_id_key_for_column(&table, col_id),
      None => Ok((
        AutoIdKey::column(tenant_id.get(), db_id.get(), 0, pg_oid)?,
        AutoIdKind::Int8,
      )),
    }
  }

  /// Resolves `(table_id, col_id)` from durable catalog storage when a
  /// concurrent metadata invalidation evicted `dir` before async refill.
  async fn auto_key_from_catalog(
    &self,
    target: SequenceTarget<'_>,
    pg_oid: u32,
    budget: TimeoutBudget,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    let table_li = self
      .catalog
      .list_table_with_ext_li(target.tenant_id, target.db_id, budget)
      .await?;
    for (meta, ext_li) in table_li {
      if meta.schema_id != target.schema_id {
        continue;
      }
      let decoded = catalog_store::decode_table_ext(&meta, &ext_li)?;
      let Some(col_id) = decoded.identity_col else {
        continue;
      };
      let Some(col) = meta.column(col_id) else {
        continue;
      };
      let expected = format!("{}_{}_seq", meta.name.as_str(), col.name.as_str());
      if expected.eq_ignore_ascii_case(target.name) {
        return auto_id_key_for_column(&meta, col_id);
      }
    }
    Ok((
      AutoIdKey::column(target.tenant_id.get(), target.db_id.get(), 0, pg_oid)?,
      AutoIdKind::Int8,
    ))
  }

  /// Resolves one sequence entry and its distributed AutoId key, falling back to
  /// durable catalog storage when an intervening invalidation cleared `dir`.
  async fn resolve_sequence_and_key(
    &self,
    target: SequenceTarget<'_>,
    budget: TimeoutBudget,
  ) -> Result<(SequenceEntry, AutoIdKey, AutoIdKind, bool)> {
    let cached = self
      .dir
      .borrow()
      .sequence_in(
        target.tenant_id,
        target.db_id,
        target.schema_id,
        target.name,
      )
      .cloned();
    if let Some(entry) = cached {
      let (key, kind) = self.auto_key(
        target.tenant_id,
        target.db_id,
        target.schema_id,
        target.name,
        entry.meta.pg_oid,
      )?;
      return Ok((entry, key, kind, true));
    }
    let obj_li = self
      .catalog
      .list_seq_li(target.tenant_id, target.db_id, target.schema_id, budget)
      .await?;
    let mut found = None;
    for obj in obj_li {
      let entry = catalog_store::decode_sequence_entry(&obj)?;
      if entry.meta.name.as_str().eq_ignore_ascii_case(target.name) {
        found = Some(entry);
        break;
      }
    }
    let Some(entry) = found else {
      return Err(Error::Session(format!(
        "sequence \"{}\" does not exist",
        target.name
      )));
    };
    let (key, kind) = self
      .auto_key_from_catalog(target, entry.meta.pg_oid, budget)
      .await?;
    Ok((entry, key, kind, false))
  }

  /// Reserves the next value of one sequence from the distributed allocator.
  pub(crate) async fn alloc_nextval(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let target = SequenceTarget {
      tenant_id,
      db_id,
      schema_id,
      name,
    };
    let (entry, key, kind, _) = self.resolve_sequence_and_key(target, budget).await?;
    if entry.increment_by <= 0 {
      return Err(Error::Session(format!(
        "sequence \"{name}\" requires a positive increment"
      )));
    }
    let count = u64::try_from(entry.increment_by)
      .map_err(|_| Error::Session(String::from("sequence increment is too large")))?;
    // The wall clock only paces cache refills; the CAS allocator orders values.
    let range = self
      .auto_id
      .alloc_batch_budget(key, kind, count, now_ms(), budget)
      .await
      .map_err(|err| Error::Session(err.to_string()))?;
    let value = *range.start();
    if value < entry.min_value || value > entry.max_value {
      return Err(Error::Session(format!(
        "sequence \"{name}\" exceeded its bounds"
      )));
    }
    if let Some(slot) = self
      .dir
      .borrow_mut()
      .sequence_mut_in(tenant_id, db_id, schema_id, name)
    {
      slot.current_val = value;
      slot.called = true;
    }
    self
      .sequence
      .borrow_mut()
      .setval_local(tenant_id, db_id, schema_id, name, value);
    if let Some(core) = &self.core_sequence {
      core
        .borrow_mut()
        .setval_local(tenant_id, db_id, schema_id, name, value);
    }
    Ok(value)
  }

  /// Persists and rebases a sequence watermark for `setval` or `RESTART IDENTITY`.
  pub(crate) async fn apply_setval(
    &self,
    req: &SetvalRequest,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let target = SequenceTarget {
      tenant_id: req.tenant_id,
      db_id: req.db_id,
      schema_id: req.schema_id,
      name: &req.name,
    };
    let (mut entry, key, kind, was_resident) =
      self.resolve_sequence_and_key(target, budget).await?;
    if req.value < entry.min_value || req.value > entry.max_value {
      return Err(Error::Session(format!(
        "setval: value {} is out of bounds for sequence \"{}\" ({}..{})",
        req.value, req.name, entry.min_value, entry.max_value
      )));
    }
    entry.meta.start = req.value;
    entry.current_val = req.value;
    entry.called = req.is_called;
    catalog_store::persist_sequence_row(&self.catalog, req.tenant_id, req.db_id, &entry, budget)
      .await?;
    if was_resident {
      self
        .dir
        .borrow_mut()
        .insert_sequence(req.tenant_id, req.db_id, entry.clone());
    } else {
      self
        .dir
        .borrow_mut()
        .update_persisted_seq_sig(req.tenant_id, req.db_id, &entry);
    }
    let watermark = if req.is_called {
      req
        .value
        .saturating_add(entry.increment_by.saturating_sub(1))
    } else {
      req.value.saturating_sub(1)
    };
    self
      .auto_id
      .force_rebase_budget(key, kind, watermark, budget)
      .await
      .map_err(|err| Error::Session(err.to_string()))?;
    self.sequence.borrow_mut().push_setval_done(req.clone());
    if let Some(core) = &self.core_sequence {
      core.borrow_mut().setval_local(
        req.tenant_id,
        req.db_id,
        req.schema_id,
        &req.name,
        req.value,
      );
    }
    Ok(())
  }

  /// Reserves every value requested since the last refill round.
  pub(crate) async fn refill_pending(&self, budget: TimeoutBudget) -> Result<()> {
    let setval_li = self.sequence.borrow_mut().take_setval_li();
    for req in setval_li {
      self.apply_setval(&req, budget).await?;
    }
    let request_li = self.sequence.borrow_mut().take_request_li();
    for request in request_li {
      let value = self
        .alloc_nextval(
          request.tenant_id,
          request.db_id,
          request.schema_id,
          &request.name,
          budget,
        )
        .await?;
      self.sequence.borrow_mut().push_allocated(
        request.tenant_id,
        request.db_id,
        request.schema_id,
        &request.name,
        value,
      );
    }
    Ok(())
  }
}
