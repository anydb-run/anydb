//! Regression coverage for `DmlHostSpi` FK batch prefetching and cascade hooks
//! across `InsertExec`, `UpdateExec`, and `DeleteExec`.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, SqlType, TimeoutBudget};
use anydb_catalog::TableMeta;
use anydb_exec::{
  DeleteCfg, DeleteExec, DmlEvent, DmlHostSpi, Error as ExecError, ExecContext, InsertExec,
  PhysExec, Result as ExecResult, ScalarExpr, UpdateCfg, UpdateExec, ValuesExec,
};
use anydb_index::Handle;
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;
use hio_sync::Mutex;

use super::{TestResult, begin, insert_cfg, int, table_meta, text};
use crate::support::BaseHost;

type CascadeCallLog = Rc<RefCell<Vec<(DmlEvent, i64)>>>;

struct FkHookHost {
  inner: BaseHost<ScopedMemKvStore>,
  txn: Rc<Mutex<SqlTxn<ScopedMemKvStore>>>,
  store: TableStore,
  prefetch_calls: Rc<RefCell<Vec<usize>>>,
  cascade_calls: CascadeCallLog,
  mutated_self: Cell<bool>,
  cascade_delete_id: Option<i64>,
}

impl FkHookHost {
  fn new(meta: TableMeta, txn: Rc<Mutex<SqlTxn<ScopedMemKvStore>>>, store: TableStore) -> Self {
    Self {
      inner: BaseHost::new(meta),
      txn,
      store,
      prefetch_calls: Rc::new(RefCell::new(Vec::new())),
      cascade_calls: Rc::new(RefCell::new(Vec::new())),
      mutated_self: Cell::new(false),
      cascade_delete_id: None,
    }
  }
}

impl DmlHostSpi<ScopedMemKvStore> for FkHookHost {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    self.inner.validate_row(projection, row)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    self.inner.resolve_handle(store, projection, row, pk_col_li)
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    self.inner.coerce_value(store, col_id, value)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn has_fk(&self) -> bool {
    true
  }

  fn cascade_mutated_table(&self, phys_table_id: i64) -> bool {
    self.mutated_self.get() && phys_table_id == self.store.meta().phys_table_id
  }

  async fn prefetch_fk_batch(
    &mut self,
    _event: DmlEvent,
    row_li: &[&[OwnedDatum]],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self.prefetch_calls.borrow_mut().push(row_li.len());
    Ok(())
  }

  async fn apply_fk_cascade(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    let row = old_row.unwrap_or(new_row);
    let id = match row.first() {
      Some(OwnedDatum::Int8(id)) => *id,
      _ => -1,
    };
    self.cascade_calls.borrow_mut().push((event, id));
    if let Some(target_del_id) = self.cascade_delete_id
      && id == 1
    {
      // Simulate a self-referencing cascade deleting `target_del_id` while
      // outer DeleteExec still holds `target_del_id` in its locked batch.
      let mut txn = self.txn.lock().await;
      let deleted = self
        .store
        .delete(&mut txn, &Handle::Int(target_del_id))
        .await
        .map_err(ExecError::from)?;
      if deleted {
        self.mutated_self.set(true);
      }
    }
    Ok(())
  }
}

#[test]
fn fk_host_hooks_prefetch_batch_and_skip_cascade_deleted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    // 1. InsertExec batch calls prefetch_fk_batch once for all 3 rows.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("a")],
        vec![int(2), text("b")],
        vec![int(3), text("c")],
      ],
    )));
    let mut insert_exec = InsertExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      insert_cfg(Vec::new()),
    )?;
    let mut host = FkHookHost::new(
      meta.clone(),
      Rc::clone(&txn),
      TableStore::new(meta.clone(), ColId::new(1))?,
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    while insert_exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await?
      .is_some()
    {}
    assert_eq!(host.prefetch_calls.borrow().as_slice(), &[3]);

    // 2. UpdateExec pure batch calls prefetch_fk_batch and apply_fk_cascade per row.
    let upd_input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("a"), int(0)],
        vec![int(2), text("b"), int(0)],
      ],
    )));
    let upd_cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut update_exec = UpdateExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      upd_input,
      upd_cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))]);
    let mut upd_host = FkHookHost::new(
      meta.clone(),
      Rc::clone(&txn),
      TableStore::new(meta.clone(), ColId::new(1))?,
    );
    while update_exec
      .next_chunk_with_host(&mut ctx, &mut upd_host)
      .await?
      .is_some()
    {}
    assert_eq!(upd_host.prefetch_calls.borrow().as_slice(), &[2]);
    assert_eq!(
      upd_host.cascade_calls.borrow().as_slice(),
      &[(DmlEvent::Update, 1), (DmlEvent::Update, 2)]
    );

    // 3. DeleteExec skips row 2 cleanly after row 1's cascade deleted row 2.
    let del_input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("updated"), int(0)],
        vec![int(2), text("updated"), int(0)],
        vec![int(3), text("c"), int(0)],
      ],
    )));
    let del_cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut del_exec = DeleteExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      del_input,
      del_cfg,
    );
    let mut del_host = FkHookHost::new(meta, Rc::clone(&txn), store);
    del_host.cascade_delete_id = Some(2);
    while del_exec
      .next_chunk_with_host(&mut ctx, &mut del_host)
      .await?
      .is_some()
    {}
    assert_eq!(del_exec.affected_cnt(), 2);
    assert_eq!(
      del_host.cascade_calls.borrow().as_slice(),
      &[(DmlEvent::Delete, 1), (DmlEvent::Delete, 3)]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
