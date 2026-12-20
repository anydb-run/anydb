//! Data-modifying execution: `INSERT ... ON CONFLICT`, `UPDATE`, `DELETE` and
//! `MERGE`.
//!
//! The executors route every write through the dialect host, so partition
//! targeting, schema fences, triggers and secondary indexes stay out of the
//! shared write path. Correlated subqueries inside a DML clause run per locked
//! row through [`DmlCorrelatedSubquery`], and conflict probing locks the
//! arbiter before any other unique constraint.

use core::{future::Future, mem::take, slice::from_ref};
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{
  ColId, HandleKind, IndexId, LockStrength, LockWait, OwnedDatum, SqlType, TimeoutBudget,
};
use anydb_index::{
  ExprPlan, Handle, IndexEntry, IndexSpec, LOCAL_INCLUDE_TAG, Row as IndexRow, compile_expr,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{MergeMatch, ParamRef};
use anydb_store::{SqlTxn, TableStore};
use anydb_tuple::{
  CLUSTERED_NON_UNIQUE_INDEX_VALUE, MIN_COMMON_HANDLE_LEN, NON_UNIQUE_INDEX_VALUE,
};
use hio::sync::Mutex;
use ihash::{HashMap, HashSet};

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, take_row_slice},
  compile::expr_is_pure,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool},
  operator::{ExecutorMeta, PhysExec, collect_work_mem_async},
  runtime_filter::canonical_encode,
  scan::{datum_to_i64, encode_pk_handle_for_col_li, project_row},
};

include!("dml/host.rs");

include!("dml/autoid.rs");

include!("dml/conflict.rs");

include!("dml/subquery.rs");

include!("dml/insert.rs");

include!("dml/support.rs");

include!("dml/update.rs");

include!("dml/delete.rs");

include!("dml/merge.rs");

include!("dml/merge_action.rs");
