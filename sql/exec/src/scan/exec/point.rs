// Direct point and batch point lookup state.

/// Direct point or batch point lookup with residual filtering and row locks.
pub struct PointGetExec<B: KvClient = TiKvClient> {
  store: TableStore,
  txn: Rc<Mutex<SqlTxn<B>>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(LockStrength, LockWait)>,
  shape: ReadShape,
  done: bool,
  /// Decoded rows waiting for a bounded pull.
  pending_row_li: Vec<DataRow>,
  /// Next row of the pending buffer.
  cursor: usize,
  /// Whether the single lookup already ran.
  fetched: bool,
}
