//! `COPY FROM`/`COPY TO` with pipelined and pessimistic write paths.

use core::{mem::take as mem_take, str::FromStr};
use std::rc::Rc;

use anydb_base::{
  ColId, JsonbDoc, LockStrength, LockWait, OwnedDatum, SqlArray, SqlDecimal, SqlType,
};
use anydb_index::Handle;
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use jiff::Timestamp;

use crate::{
  chunk::DataRow,
  context::ExecContext,
  dml::{
    ConflictProbe, compile_probe_li, fresh_row, handle_of_row, unique_conflict, unique_probe_key_li,
  },
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
};

include!("copy/part_1.rs");

include!("copy/part_2.rs");
