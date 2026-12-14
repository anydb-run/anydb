//! Vectorized pull operators.
//!
//! The async pull loop uses an explicit `match self` so no virtual table or
//! boxed future sits on the hot path. The synchronous metadata trait
//! [`ExecutorMeta`] is the only `#[enum_dispatch]` surface. Portal truncation
//! lives only in [`PhysExec::pull_portal`]; internal parent-child pulls consume
//! whole batches so a nested operator never observes `max_row`.

use core::{
  cell::RefCell,
  cmp::Ordering,
  future::Future,
  iter::repeat_n,
  mem::{size_of, take},
  pin::Pin,
};
use std::{
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
};

use anydb_base::{ColId, Datum, OwnedDatum, SqlArray, SqlType};
use anydb_index::Handle;
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::SubqueryKind;
use anydb_sql_dialect::{DefaultNullOrder, SqlDialect};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};
use anydb_store::{SqlTxn, TableStore};
use enum_dispatch::enum_dispatch;
use hio::sync::Mutex;
use ihash::{HashMap, HashMapExt, HashSet};
use smallvec::SmallVec;

use crate::{
  aggregate::{
    AggSpec, AggregateExec, GroupState, feed_group_row, finalize_group_agg, init_empty_percentile,
    new_group_state,
  },
  analyze::AnalyzeExec,
  chunk::{
    ColumnVec, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem, row_work_mem_byte,
    take_row_slice,
  },
  context::ExecContext,
  copy::CopyToExec,
  dml::{DeleteExec, DmlHostSpi, InsertExec, MergeExec, UpdateExec},
  error::{Error, Result},
  eval::{
    OuterRowCell, SubqueryCell, SysViewHostSpi, eval_batch_async, eval_row_async,
    slot_aligned_param_li,
  },
  expr::{BoundScalar, Predicate, ScalarExpr, cmp_datum},
  hierarchy::HierarchyExec,
  runtime_filter::{
    RuntimeFilter, canonical_encode_datum_into, canonical_encode_into, exact_encode_datum_into,
  },
  scan::{ScanExec, encode_pk_handle_ordered},
  sequence::SequenceExec,
  spill::{RunFilterKind, SpillBackend, SpillManager, SpillRunReader, context_spill},
  table_func::TableFuncExec,
  window::WindowExec,
};

include!("operator/pipeline.rs");

include!("operator/project.rs");

include!("operator/distinct.rs");

include!("operator/sort.rs");

include!("operator/hash_join.rs");

include!("operator/hash_join_grace.rs");

include!("operator/merge_join.rs");

include!("operator/correlated.rs");

include!("operator/lateral.rs");

include!("operator/recursive.rs");
