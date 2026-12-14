//! `COPY FROM`/`COPY TO` with pipelined and pessimistic write paths.

use core::{fmt::Write as _, mem::take as mem_take, str::FromStr};
use std::rc::Rc;

use anydb_base::{
  ColId, JsonbDoc, LockStrength, LockWait, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayRef,
  SqlDecimal, SqlType, write_date, write_time,
};
use anydb_index::Handle;
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use jiff::{Timestamp, tz::TimeZone};

use crate::{
  chunk::{DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  dml::{
    ArbiterFilter, ConflictProbe, DmlHostSpi, compile_probe_li, eval_default_cell, eval_pred_row,
    fresh_row, handle_of_row, unique_conflict, unique_probe_key_li,
  },
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
  operator::{ExecutorMeta, PhysExec, next_boxed},
};

include!("copy/format.rs");

include!("copy/parse.rs");

include!("copy/to.rs");
