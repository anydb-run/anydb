//! Hash and streamed aggregation, two-stage finalization and grouping sets.

use core::{
  cmp::Ordering,
  future::Future,
  mem::{replace, size_of, take},
  ops::Range,
  pin::Pin,
  slice::from_ref,
};
use std::collections::VecDeque;

use anydb_base::{
  Datum, MAX_SMALL_SCALE, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, jsonb_build_array,
  jsonb_build_object,
};
use anydb_expr::ExprNode;
use anydb_plan::{AggFunc, PlanIr};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, num_bigint::BigInt};
use flat_ht::FlatGroupTable;
use hipstr::LocalHipStr;
use ihash::{HashSet, hash64};
use smallvec::SmallVec;
use zmij::Buffer as ZmijBuffer;

use crate::{
  bitmap::bitmap_get,
  checkpoint::try_sort_by_fallback,
  chunk::{ColumnVec, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem},
  context::{ExecBackend, ExecContext},
  eq_key::{append_eq_key_col_li, encode_eq_key_col_li},
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, effective_work_mem, encode_row_key_into_small, next_boxed},
  parallel::{ChunkStatus, PARALLEL_MIN_ROWS, ParallelAggRun, decode_groups, encode_groups},
  runtime_filter::next_spill_salt,
  spill::{HioSpillDevice, RunFilterKind, SpillManager},
};

include!("aggregate/state_spec.rs");

include!("aggregate/state.rs");

include!("aggregate/table.rs");

include!("aggregate/finalize.rs");

include!("aggregate/distinct.rs");

include!("aggregate/partial.rs");

include!("aggregate/int_fast.rs");

include!("aggregate/hash.rs");

include!("aggregate/parallel.rs");

include!("aggregate/stream.rs");

include!("aggregate/spill_output.rs");

include!("aggregate/spill.rs");
