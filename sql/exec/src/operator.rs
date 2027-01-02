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
  hash::Hasher,
  iter::repeat_n,
  mem::{size_of, swap, take},
  pin::Pin,
  slice,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{
  ColId, Datum, MemReservation, OwnedDatum, PrefixRange, SPLITMIX_GAMMA, SqlArray, splitmix64,
};
use anydb_expr::{BinaryOp, EvalCtx, ExprId, ExprIr, ExprNode, cast_datum, eval_row};
use anydb_index::Handle;
use anydb_plan::{Slot, SubqueryKind};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{DefaultNullOrder, SqlDialect};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};
use anydb_store::{SqlTxnHandle, TableStore};
use enum_dispatch::enum_dispatch;
use flat_ht::{ChainCursor, FlatMultiMap};
use ihash::{HashMap, HashMapExt, HashSet, IHasher};
use smallvec::SmallVec;

use crate::{
  aggregate::{
    AggSpec, AggregateExec, GroupState, feed_group_row, finalize_group_agg, init_empty_percentile,
    new_group_state,
  },
  analyze::AnalyzeExec,
  bitmap::{
    bitmap_all_ones, bitmap_clear, bitmap_get, bitmap_grow_zero, bitmap_resize_clear, bitmap_set,
  },
  checkpoint::{sort_index_byte, try_sort_by, try_sort_by_fallback, try_sort_by_in_place},
  chunk::{
    ColumnVec, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, SharedColTy, ensure_work_mem,
    row_work_mem_byte, take_row_slice,
  },
  context::{AmbientFuture, ExecBackend, ExecContext},
  copy::CopyToExec,
  dml::{DeleteExec, DmlHostSpi, InsertExec, MergeExec, UpdateExec},
  eq_key::encode_eq_key_col_li,
  error::{Error, Result},
  eval::{
    OuterRowCell, SubqueryCell, SysViewHostSpi, eval_batch_async, eval_row_async,
    slot_aligned_param_li,
  },
  expr::{BoundScalar, Predicate, ScalarExpr, cmp_datum},
  hierarchy::HierarchyExec,
  runtime_filter::{
    RuntimeFilter, canonical_encode_datum_into, canonical_hash_datum, salted_partition,
  },
  scan::{ScanExec, datum_to_i64, encode_pk_handle_ordered},
  sequence::SequenceExec,
  spill::{
    HioSpillDevice, RunFilterKind, SPILL_BLOCK_ROW_CNT, SpillManager, SpillPartReader,
    SpillRunBuilder, SpillRunReader, context_spill, encode_chunk_range, pack_spill_frame,
  },
  table_func::TableFuncExec,
  window::WindowExec,
};

include!("operator/pipeline.rs");

include!("operator/project_batch.rs");

include!("operator/project_srf.rs");

include!("operator/project.rs");

include!("operator/distinct.rs");

include!("operator/sort/key.rs");

include!("operator/sort/merge.rs");

include!("operator/sort/exec.rs");

include!("operator/hash_join_decl.rs");

include!("operator/hash_join_grace_state.rs");

include!("operator/hash_join/mod.rs");

include!("operator/hash_join_grace.rs");

include!("operator/hash_join_grace_out.rs");

include!("operator/hash_join_grace_split.rs");

include!("operator/merge_join/collect.rs");

include!("operator/merge_join/set_op.rs");

include!("operator/merge_join/subquery.rs");

include!("operator/correlated.rs");

include!("operator/lateral.rs");

include!("operator/recursive.rs");
