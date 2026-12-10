//! PostgreSQL 19 window evaluation with `ROWS`, `RANGE` and `GROUPS` frames.

use core::{
  cmp::Ordering,
  mem::{size_of, take},
};
use std::collections::VecDeque;

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use anydb_kv::{TiKvClient, KvClient};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use bigdecimal::BigDecimal;
use ihash::HashMap;
use jiff::Timestamp;

use crate::{
  aggregate::AggState,
  chunk::{DataChunk, DataRow, ensure_work_mem, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, SortKeySpec, cmp_row, collect_all_async, row_key},
};

include!("window/exec.rs");

include!("window/frame.rs");
