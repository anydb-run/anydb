//! PostgreSQL 19 window evaluation with `ROWS`, `RANGE` and `GROUPS` frames.

use core::{
  cmp::Ordering,
  mem::take,
  ops::Range,
};
use std::collections::VecDeque;

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use bigdecimal::BigDecimal;
use ihash::HashMap;
use jiff::Timestamp;

use crate::{
  aggregate::AggState,
  checkpoint::{StepCounter, try_sort_by, try_sort_by_in_place},
  chunk::{DataChunk, DataRow, row_work_mem_byte, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, SortKeySpec, cmp_row, collect_work_mem_async, row_key},
};

include!("window/exec.rs");
include!("window/agg.rs");

include!("window/frame.rs");

/// Frame view plus the monotonic tick counter shared by frame scans.
struct FrameScan<'a, 'b> {
  view: FrameView<'a>,
  step: &'b mut StepCounter,
}

impl FrameScan<'_, '_> {
  fn tick<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()> {
    ctx.tick(self.step.next())
  }
}
