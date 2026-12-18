//! Shared concrete host and pull helper for the executor tests.
//!
//! The production executor never builds an implicit host, so every test that
//! drives an `INSERT`/`UPDATE`/`DELETE`/`MERGE` operator must pass one. This
//! module supplies [`BaseHost`] and [`pull`]; tests needing custom hooks wrap
//! them via `TestDmlHost`.

use core::marker::PhantomData;

use anydb_catalog::TableMeta;
use anydb_exec::{
  BeforeOutcome, DataRow, DmlEvent, DmlHostSpi, Error, IndexHandle, PartitionTarget, PhysExec,
  Result, SysViewHostSpi,
};
use anydb_kv::KvClient;

/// Shared concrete host backing every executor test.
pub struct BaseHost<B: KvClient = anydb_kv_mock::MockTiKvClient> {
  pub(crate) meta: TableMeta,
  _kv: PhantomData<B>,
}

impl<B: KvClient> BaseHost<B> {
  /// Builds the host from the target descriptor.
  pub const fn new(meta: TableMeta) -> Self {
    Self {
      meta,
      _kv: PhantomData,
    }
  }
}

impl<B: KvClient> DmlHostSpi<B> for BaseHost<B> {
  fn validate_row(
    &self,
    projection: &[anydb_base::ColId],
    row: &[anydb_base::OwnedDatum],
  ) -> Result<()> {
    for (col, value) in projection.iter().zip(row) {
      let Some(column) = self.meta.column(*col) else {
        continue;
      };
      if !column.dropped && column.not_null && value.is_null() {
        return Err(Error::Invalid(
          "null value in column violates not-null constraint",
        ));
      }
    }
    Ok(())
  }

  fn resolve_handle(
    &self,
    store: &anydb_store::TableStore,
    projection: &[anydb_base::ColId],
    row: &[anydb_base::OwnedDatum],
    pk_col_li: &[anydb_base::ColId],
  ) -> Result<anydb_index::Handle> {
    let mut val_li = Vec::with_capacity(pk_col_li.len());
    for col in pk_col_li {
      let slot = projection
        .iter()
        .position(|item| item == col)
        .ok_or(Error::Invalid("primary key column is not projected"))?;
      val_li.push(
        row
          .get(slot)
          .ok_or(Error::Invalid("primary key column is missing from the row"))?,
      );
    }
    anydb_exec::encode_pk_handle_for_col_li(store.meta(), pk_col_li, &val_li)
      .ok_or(Error::Invalid("unsupported primary key type"))
  }

  fn coerce_value(
    &self,
    _store: &anydb_store::TableStore,
    _col_id: anydb_base::ColId,
    value: anydb_base::OwnedDatum,
  ) -> Result<anydb_base::OwnedDatum> {
    Ok(value)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(&self.meta)
  }

  async fn before_stmt(&mut self, _event: DmlEvent) -> Result<()> {
    Ok(())
  }

  async fn before_row(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _old_row: Option<&[anydb_base::OwnedDatum]>,
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<BeforeOutcome> {
    Ok(BeforeOutcome::Keep)
  }

  async fn compute_generated_col_li(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<()> {
    Ok(())
  }

  async fn validate_check_constraint_li(
    &mut self,
    _event: DmlEvent,
    _row: &[anydb_base::OwnedDatum],
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<bool> {
    Ok(true)
  }

  async fn validate_fk(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[anydb_base::OwnedDatum]>,
    _new_row: &[anydb_base::OwnedDatum],
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<()> {
    Ok(())
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[anydb_base::OwnedDatum],
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<Option<PartitionTarget>> {
    Ok(None)
  }

  async fn maintain_custom_index(
    &mut self,
    _event: DmlEvent,
    _handle: IndexHandle<'_>,
    _store: &anydb_store::TableStore,
    _old_row: Option<&[anydb_base::OwnedDatum]>,
    _new_row: &[anydb_base::OwnedDatum],
  ) -> Result<()> {
    Ok(())
  }

  async fn capture_transition_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[anydb_base::OwnedDatum]>,
    _new_row: &[anydb_base::OwnedDatum],
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<()> {
    Ok(())
  }

  async fn after_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[anydb_base::OwnedDatum]>,
    _new_row: &[anydb_base::OwnedDatum],
    _view: (&anydb_store::TableStore, &[anydb_base::ColId]),
  ) -> Result<()> {
    Ok(())
  }

  async fn after_stmt(&mut self, _event: DmlEvent) -> Result<()> {
    Ok(())
  }

  async fn eval_default(
    &mut self,
    _col_id: anydb_base::ColId,
    _expr: &str,
    _generated: bool,
  ) -> Result<Option<anydb_base::OwnedDatum>> {
    Ok(None)
  }
  fn has_before_insert_trigger(&self) -> bool {
    false
  }

  fn has_partition_key(&self) -> bool {
    false
  }
}

/// Pulls one batch through a stateless base host.
pub async fn pull<B: KvClient, D: anydb_sql_dialect::SqlDialect, P: SysViewHostSpi>(
  exec: &mut PhysExec<B>,
  ctx: &mut anydb_exec::ExecContext<D, P, B>,
) -> Result<Option<anydb_exec::DataChunk>> {
  match exec.store_handle() {
    Some(store) => {
      let mut host = BaseHost::<B>::new(store.meta().clone());
      exec.next_chunk_with_host(ctx, &mut host).await
    }
    None => exec.next_chunk(ctx).await,
  }
}
