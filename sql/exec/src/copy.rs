//! `COPY FROM`/`COPY TO` with pipelined and pessimistic write paths.

use core::{fmt::Write as _, mem::take as mem_take, str::FromStr};

use anydb_base::{
  ColId, Datum, JsonbDoc, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayRef, SqlDecimal, write_date,
  write_time,
};
use anydb_expr::{EvalCtx, cast_datum};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, SqlTxnHandle, TableStore};
use jiff::{Timestamp, tz::TimeZone};
use pg_bytea::error::Error as ByteaError;

use crate::{
  chunk::{DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  dml::{DeferredAutoId, DmlHostSpi, InsertCfg, InsertExec},
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
  operator::{ExecutorMeta, PhysExec, ValuesExec, next_boxed},
};

include!("copy/format.rs");

include!("copy/parse.rs");

include!("copy/to.rs");
