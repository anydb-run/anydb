//! Static scan sources: TiKV DAG, point lookup, two-stage index lookup and
//! virtual system views.
//!
//! The source enum is static; synchronous metadata is exposed through
//! [`ExecutorMeta`], while the asynchronous pull dispatches through
//! `match self` and boxes the selected variant future. The box keeps
//! debug-profile poll frames small enough for the default 2 MiB test stack;
//! it only moves the existing per-batch hand-off allocation, it does not add
//! a second one.

use std::{
  borrow::Cow,
  collections::VecDeque,
  mem::{replace, size_of},
  rc::Rc,
  time::Instant,
};

use anydb_base::{
  ColId, Datum, KeyBound, KeyRange, LockStrength, LockWait, OwnedDatum, SqlDecimal, SqlType,
  TimeoutBudget, strinc,
};
use anydb_catalog::{ConstraintKind, IndexMeta, TableMeta};
use anydb_index::{
  EXPR_MAGIC, Handle, IndexEntry, IndexKeyBuf, IndexSpec, compile_expr, encode_key_col_into,
};
use anydb_kv::{
  CoprClient, CoprOpt, CoprRow, CoprRun, CoprValue, DagPlan, KeyspaceCodec, KvBackend,
  LocalRegionCache, PagingRamp, ReadMode, decode_select, field_type,
};
use anydb_kv_proto::tipb::FieldType;
use anydb_plan::SystemColumn;
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use ihash::HashSet;
use jiff::Timestamp;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
  operator::{ExecutorMeta, PullFut},
};

include!("scan/part_1.rs");

include!("scan/part_2.rs");

include!("scan/part_3.rs");

include!("scan/part_4.rs");
