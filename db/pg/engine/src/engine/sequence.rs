//! Distributed sequence allocation over the resident catalog view.

use core::{cell::RefCell, future::Future, num::NonZeroU32};
use std::rc::Rc;

use anydb_autoid::{AutoIdErr, AutoIdKey, AutoIdKind};
use anydb_base::{DatabaseId, OrgId, SchemaId, TimeoutBudget, now_ms};
use anydb_catalog::Catalog;
use anydb_exec::AutoIdCache;
use anydb_pg_sysview::{SequenceState, SetvalRequest};
use anydb_spi_kv::KvStore;

#[cfg(feature = "cron")]
use super::cron::CronEvalHooks;
use super::{
  OrgCatalog, SequenceEntry, auth::AuthEvalHooks, auto_id_key_for_column, dns::DnsControlEvalHooks,
  mail::MailEvalHooks, s3::S3EvalHooks, tls_cert::TlsCertEvalHooks, trigger::TriggerEvalHooks,
};
use crate::{Error, Result, catalog_store};

/// Converts one auto-id failure without flattening its structured cause.
fn auto_id_err(err: AutoIdErr) -> Error {
  match err {
    AutoIdErr::Timeout(kind) => Error::Timeout(kind),
    other => Error::AutoId(Box::new(other)),
  }
}

/// Namespace and identifier of one sequence lookup.
#[derive(Clone, Copy)]
struct SequenceTarget<'a> {
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  name: &'a str,
}

/// Replay hooks synchronized around one sequence evaluation frame.
pub(crate) struct ControlEvalHooks {
  #[cfg(feature = "cron")]
  pub(crate) cron: Option<Rc<dyn CronEvalHooks>>,
  pub(crate) mail: Rc<dyn MailEvalHooks>,
  pub(crate) auth: Rc<dyn AuthEvalHooks>,
  pub(crate) s3: Rc<dyn S3EvalHooks>,
  pub(crate) tls_cert: Rc<dyn TlsCertEvalHooks>,
  pub(crate) trigger: Rc<dyn TriggerEvalHooks>,
  pub(crate) dns: Rc<dyn DnsControlEvalHooks>,
}

#[cfg(feature = "cron")]
type CronEvalSlot = (Rc<dyn CronEvalHooks>, u64);

/// Balances [`SequenceState::begin_eval`] and [`SequenceState::finish_eval`]
/// (and cron/mail replay framing) around one retryable routine, including early error returns.
pub(crate) struct SequenceEvalGuard {
  sequence: Rc<RefCell<SequenceState>>,
  #[cfg(feature = "cron")]
  cron: Option<CronEvalSlot>,
  mail: (Rc<dyn MailEvalHooks>, u64),
  auth: (Rc<dyn AuthEvalHooks>, u64),
  s3: (Rc<dyn S3EvalHooks>, u64),
  tls_cert: (Rc<dyn TlsCertEvalHooks>, u64),
  trigger: (Rc<dyn TriggerEvalHooks>, u64),
  dns: (Rc<dyn DnsControlEvalHooks>, u64),
}

impl SequenceEvalGuard {
  /// Marks the start of one retryable routine evaluation with synchronized replay hooks.
  pub(crate) fn with_hooks(sequence: Rc<RefCell<SequenceState>>, hooks: ControlEvalHooks) -> Self {
    let key = Rc::as_ptr(&sequence) as usize as u64;
    sequence.borrow_mut().begin_eval();
    #[cfg(feature = "cron")]
    let cron = hooks.cron.map(|cron_hooks| {
      cron_hooks.begin_eval(key);
      (cron_hooks, key)
    });
    hooks.mail.begin_eval(key);
    hooks.auth.begin_eval(key);
    hooks.s3.begin_eval(key);
    hooks.tls_cert.begin_eval(key);
    hooks.trigger.begin_eval(key);
    hooks.dns.begin_eval(key);
    Self {
      sequence,
      #[cfg(feature = "cron")]
      cron,
      mail: (hooks.mail, key),
      auth: (hooks.auth, key),
      s3: (hooks.s3, key),
      tls_cert: (hooks.tls_cert, key),
      trigger: (hooks.trigger, key),
      dns: (hooks.dns, key),
    }
  }
}

impl Drop for SequenceEvalGuard {
  fn drop(&mut self) {
    self.sequence.borrow_mut().finish_eval();
    #[cfg(feature = "cron")]
    if let Some((cron, key)) = &self.cron {
      cron.finish_eval(*key);
    }
    self.mail.0.finish_eval(self.mail.1);
    self.auth.0.finish_eval(self.auth.1);
    self.s3.0.finish_eval(self.s3.1);
    self.tls_cert.0.finish_eval(self.tls_cert.1);
    self.trigger.0.finish_eval(self.trigger.1);
    self.dns.0.finish_eval(self.dns.1);
  }
}

/// Shared handles used to allocate one sequence value.
///
/// The struct owns only `Rc` clones so a system-function host can reserve a
/// value from an async callback without borrowing the whole engine.
#[derive(Clone)]
pub(crate) struct SequenceRuntime<B: KvStore + Clone + 'static> {
  auto_id: Rc<AutoIdCache<B>>,
  catalog: Rc<Catalog<B>>,
  dir: Rc<RefCell<OrgCatalog>>,
  sequence: Rc<RefCell<SequenceState>>,
  /// Core-level sequence telemetry mirror updated alongside per-session state.
  core_sequence: Option<Rc<RefCell<SequenceState>>>,
}

impl<B: KvStore + Clone + 'static> SequenceRuntime<B> {
  /// Builds a runtime over the sequence and catalog handles of one engine core.
  pub(crate) fn new(
    auto_id: Rc<AutoIdCache<B>>,
    catalog: Rc<Catalog<B>>,
    dir: Rc<RefCell<OrgCatalog>>,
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
  /// A sequence created for a `SERIAL`/identity column shares the DML column
  /// key, so explicit `nextval` and implicit allocation never collide. Every
  /// other sequence, including one attached later through `ALTER SEQUENCE ...
  /// OWNED BY`, uses `(table_id = 0, col_id = pg_oid)` and never touches the
  /// owning column's watermark. Ownership is read from the resident entry, so
  /// no table scan or name reconstruction runs on the allocation path.
  pub(crate) fn auto_key(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: NonZeroU32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    let owned_by = self
      .dir
      .borrow()
      .sequence_in(org_id, db_id, schema_id, name)
      .filter(|entry| entry.binds_column_auto_id)
      .and_then(|entry| entry.owned_by);
    let Some((table_id, col_id)) = owned_by else {
      return Ok((
        AutoIdKey::column(org_id.get(), db_id.get(), 0, pg_oid.get()),
        AutoIdKind::Int8,
      ));
    };
    let dir = self.dir.borrow();
    let table = dir.table_by_id(org_id, db_id, table_id).ok_or_else(|| {
      Error::Session(Box::new(format!(
        "owning table {} of sequence \"{name}\" does not exist",
        table_id.get()
      )))
    })?;
    auto_id_key_for_column(&table.meta, col_id)
  }

  /// Resolves one sequence entry and its distributed AutoId key.
  ///
  /// The caller ensures the database is resident before this runs, so the
  /// resident view is the single source of truth; a stale invalidation never
  /// empties it and therefore needs no catalog fallback.
  fn resolve_sequence_and_key(
    &self,
    target: SequenceTarget<'_>,
  ) -> Result<(SequenceEntry, AutoIdKey, AutoIdKind)> {
    let entry = self
      .dir
      .borrow()
      .sequence_in(target.org_id, target.db_id, target.schema_id, target.name)
      .cloned()
      .ok_or_else(|| {
        Error::Session(Box::new(format!(
          "sequence \"{}\" does not exist",
          target.name
        )))
      })?;
    let (key, kind) = self.auto_key(
      target.org_id,
      target.db_id,
      target.schema_id,
      target.name,
      entry.meta.pg_oid,
    )?;
    Ok((entry, key, kind))
  }

  /// Reserves the next value of one sequence from the distributed allocator.
  pub(crate) async fn alloc_nextval(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let target = SequenceTarget {
      org_id,
      db_id,
      schema_id,
      name,
    };
    let (entry, key, kind) = self.resolve_sequence_and_key(target)?;
    if entry.meta.increment <= 0 {
      return Err(Error::Session(Box::new(format!(
        "sequence \"{name}\" requires a positive increment"
      ))));
    }
    let count = u64::try_from(entry.meta.increment)
      .map_err(|_| Error::Session(Box::new(String::from("sequence increment is too large"))))?;
    // The wall clock only paces cache refills; the CAS allocator orders values.
    let mut wrapped = false;
    loop {
      let range = self
        .auto_id
        .0
        .alloc_batch_budget(key, kind, count, now_ms(), budget)
        .await
        .map_err(auto_id_err)?;
      let value = *range.start();
      if value < entry.meta.min_value || value > entry.meta.max_value {
        if entry.meta.cycle && !wrapped {
          // A cyclic sequence wraps once to MINVALUE: rewrite the durable
          // watermark to MINVALUE - 1 so the retried refill starts there.
          let next_val = entry.meta.min_value.saturating_sub(1);
          self
            .auto_id
            .0
            .reset_budget(key, kind, next_val, budget)
            .await
            .map_err(auto_id_err)?;
          wrapped = true;
          continue;
        }
        return Err(Error::Session(Box::new(format!(
          "sequence \"{name}\" exceeded its bounds"
        ))));
      }
      if let Some(slot) = self
        .dir
        .borrow_mut()
        .sequence_mut_in(org_id, db_id, schema_id, name)
      {
        slot.current_val = value;
        slot.called = true;
      }
      self
        .sequence
        .borrow_mut()
        .setval_local(org_id, db_id, schema_id, name, value);
      if let Some(core) = &self.core_sequence {
        core
          .borrow_mut()
          .setval_local(org_id, db_id, schema_id, name, value);
      }
      return Ok(value);
    }
  }

  /// Persists and rebases a sequence watermark for `setval` or `RESTART IDENTITY`.
  pub(crate) async fn apply_setval(
    &self,
    req: &SetvalRequest,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let target = SequenceTarget {
      org_id: req.org_id,
      db_id: req.db_id,
      schema_id: req.schema_id,
      name: &req.name,
    };
    let (mut entry, key, kind) = self.resolve_sequence_and_key(target)?;
    if req.value < entry.meta.min_value || req.value > entry.meta.max_value {
      return Err(Error::Session(Box::new(format!(
        "setval: value {} is out of bounds for sequence \"{}\" ({}..{})",
        req.value, req.name, entry.meta.min_value, entry.meta.max_value
      ))));
    }
    entry.current_val = req.value;
    entry.called = req.is_called;
    entry.revision = entry.revision.saturating_add(1);
    catalog_store::persist_sequence_row(&self.catalog, req.org_id, req.db_id, &entry, budget)
      .await?;
    self
      .dir
      .borrow_mut()
      .insert_sequence(req.org_id, req.db_id, entry.clone());
    let watermark = if req.is_called {
      req
        .value
        .saturating_add(entry.meta.increment.saturating_sub(1))
    } else {
      req.value.saturating_sub(1)
    };
    self
      .auto_id
      .0
      .reset_budget(key, kind, watermark, budget)
      .await
      .map_err(auto_id_err)?;
    self.sequence.borrow_mut().push_setval_done(req.clone());
    if let Some(core) = &self.core_sequence {
      core
        .borrow_mut()
        .setval_local(req.org_id, req.db_id, req.schema_id, &req.name, req.value);
    }
    Ok(())
  }

  /// Reserves every value requested since the last refill round.
  ///
  /// `ensure` brings the scope of each queued request resident before it is
  /// resolved. It returns a boxed future so the large load state machine never
  /// inflates the caller's stack frame.
  pub(crate) async fn refill_pending<F, Fut>(&self, ensure: F, budget: TimeoutBudget) -> Result<()>
  where
    F: Fn(OrgId, DatabaseId) -> Fut,
    Fut: Future<Output = Result<()>>,
  {
    let setval_li = self.sequence.borrow_mut().take_setval_li();
    for req in setval_li {
      ensure(req.org_id, req.db_id).await?;
      self.apply_setval(&req, budget).await?;
    }
    let request_li = self.sequence.borrow_mut().take_request_li();
    for request in request_li {
      ensure(request.org_id, request.db_id).await?;
      let value = self
        .alloc_nextval(
          request.org_id,
          request.db_id,
          request.schema_id,
          &request.name,
          budget,
        )
        .await?;
      self.sequence.borrow_mut().push_allocated(
        request.org_id,
        request.db_id,
        request.schema_id,
        &request.name,
        value,
      );
    }
    Ok(())
  }
}
