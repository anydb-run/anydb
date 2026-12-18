//! PostgreSQL 19 window evaluation with `ROWS`, `RANGE` and `GROUPS` frames.

use core::{
  cmp::Ordering,
  mem::{size_of, take},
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
  chunk::{DataChunk, DataRow, ensure_work_mem, row_work_mem_byte, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, SortKeySpec, cmp_row, collect_all_async, row_key},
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

#[cfg(test)]
mod tests {
  use anydb_base::TimeoutBudget;
  use anydb_sql_dialect::{NoSysView, PgDialect};

  use super::*;

  #[test]
  fn range_value_li_rejects_out_of_range_row_and_column() {
    let ctx = ExecContext::<PgDialect, NoSysView>::new(TimeoutBudget::empty());
    let row_li = vec![vec![OwnedDatum::Int8(1)]];
    let mut step = StepCounter::new();
    assert!(matches!(
      range_value_li(&row_li, &[1], 0, &ctx, &mut step),
      Err(Error::Invalid(_))
    ));
    assert!(matches!(
      range_value_li(&row_li, &[0], 1, &ctx, &mut step),
      Err(Error::Invalid(_))
    ));
  }

  #[test]
  fn pg_type_display_matches_postgres_name() {
    assert_eq!(pg_type_display(SqlType::Bool), "boolean");
    assert_eq!(pg_type_display(SqlType::Int2), "smallint");
    assert_eq!(pg_type_display(SqlType::Int4), "integer");
    assert_eq!(pg_type_display(SqlType::Int8), "bigint");
    assert_eq!(pg_type_display(SqlType::Float4), "real");
    assert_eq!(pg_type_display(SqlType::Float8), "double precision");
    assert_eq!(pg_type_display(SqlType::Varchar), "character varying");
    assert_eq!(pg_type_display(SqlType::Bpchar), "character");
    assert_eq!(pg_type_display(SqlType::VarBit), "bit varying");
    assert_eq!(
      pg_type_display(SqlType::Timestamp),
      "timestamp without time zone"
    );
    assert_eq!(
      pg_type_display(SqlType::TimestampTz),
      "timestamp with time zone"
    );
    assert_eq!(pg_type_display(SqlType::Time), "time without time zone");
    assert_eq!(pg_type_display(SqlType::TimeTz), "time with time zone");
    assert_eq!(pg_type_display(SqlType::Text), "text");
  }
}
