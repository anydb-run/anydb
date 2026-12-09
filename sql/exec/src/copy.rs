//! `COPY FROM`/`COPY TO` with pipelined and pessimistic write paths.

use core::{mem::take as mem_take, str::FromStr};
use std::rc::Rc;

use anydb_base::{
  ColId, JsonbDoc, LockStrength, LockWait, OwnedDatum, SqlArray, SqlDecimal, SqlType,
};
use anydb_index::Handle;
use anydb_kv::{KvBackend, KvClient};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;
use jiff::Timestamp;

use crate::{
  chunk::{DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  dml::{
    ArbiterFilter, ConflictProbe, compile_probe_li, eval_pred_row, fresh_row, handle_of_row,
    unique_conflict, unique_probe_key_li,
  },
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, datum_text},
  operator::{ExecutorMeta, PhysExec, next_boxed},
};

include!("copy/format.rs");

include!("copy/parse.rs");

include!("copy/to.rs");
