//! `INSERT ... ON CONFLICT` execution with deferred AutoID allocation.

use core::{future::Future, mem::size_of, slice::from_ref};
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum, SqlType, TimeoutBudget};
use anydb_index::{ExprPlan, Handle, IndexEntry, IndexSpec, Row as IndexRow, compile_expr};
use anydb_kv::KvBackend;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::MergeMatch;
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use ihash::{HashMap, HashSet};

use crate::{
  chunk::{DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool},
  operator::{ExecutorMeta, PhysExec, collect_all_async},
  runtime_filter::canonical_encode,
  scan::{datum_to_i64, encode_pk_handle_for_col_li, pk_col_li, project_row},
};

include!("dml/host.rs");

include!("dml/autoid.rs");

include!("dml/insert.rs");

include!("dml/support.rs");

include!("dml/update.rs");

include!("dml/merge.rs");
