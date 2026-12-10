//! Static scan sources: TiKV DAG, point lookup, two-stage index lookup and
//! virtual system views.
//!
//! The source enum is static; synchronous metadata is exposed through
//! [`ExecutorMeta`], while the asynchronous pull dispatches through
//! `match self` and boxes the selected variant future. The box keeps
//! debug-profile poll frames small enough for the default 2 MiB test stack;
//! it only moves the existing per-batch hand-off allocation, it does not add
//! a second one.

use std::{collections::VecDeque, mem::size_of, rc::Rc, time::Instant};

use anydb_base::{
  ColId, Datum, KeyBound, KeyRange, LockStrength, LockWait, OwnedDatum, SqlDecimal, SqlType,
  TableId, TimeoutBudget, strinc,
};
use anydb_catalog::{ConstraintKind, IndexMeta, TableMeta};
use anydb_index::{
  EXPR_MAGIC, Handle, IndexEntry, IndexKeyBuf, IndexSpec, compile_expr, encode_key_col_into,
  supports_tikv_index_pushdown_type_li,
};
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprRowRef, CoprRun, CoprStream, CoprValue, DagPlan,
  KeyspaceCodec, KvClient, LocalRegionCache, ReadMode, TiKvClient, decode_select, field_type,
};
use anydb_kv_proto::tipb::{ColumnInfo, FieldType};
use anydb_plan::{SystemColumn, opt::SCOPE_COL_ID};
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use ihash::{HashMap, HashSet};
use jiff::Timestamp;

#[cfg(feature = "cold_tier")]
use crate::chunk::take_row_slice;
use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::{SysEvalHost, SysViewHostSpi},
  expr::Predicate,
  operator::{ExecutorMeta, PullFut},
};

include!("scan/exec.rs");

include!("scan/point_get.rs");

include!("scan/pk.rs");

include!("scan/lookup.rs");

include!("scan/sample.rs");

include!("scan/table.rs");
