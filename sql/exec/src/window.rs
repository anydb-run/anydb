//! PostgreSQL 19 window evaluation with `ROWS`, `RANGE` and `GROUPS` frames.

use core::{cmp::Ordering, marker::PhantomData, ops::Range};
use std::collections::VecDeque;

use anydb_base::{Datum, OwnedDatum, SqlDecimal};
use anydb_plan::AggFunc;
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use bigdecimal::BigDecimal;
use ihash::HashMap;
use jiff::Timestamp;
use smallvec::SmallVec;

use crate::{
  aggregate::AggState,
  checkpoint::{StepCounter, try_sort_by, try_sort_by_in_place},
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem, row_work_mem_byte},
  context::{ExecBackend, ExecContext},
  eq_key::encode_eq_key_col_li,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, SortKeySpec, next_boxed},
};

include!("window/batch.rs");
include!("window/exec.rs");
include!("window/agg.rs");
include!("window/frame.rs");

/// Frame view plus the monotonic tick counter shared by frame scans.
struct FrameScan<'a, 'b> {
  view: FrameView<'a>,
  step: &'b mut StepCounter,
}

impl FrameScan<'_, '_> {
  fn tick<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()> {
    ctx.tick(self.step.next())
  }
}
