//! Static scan sources: table scan, point lookup, two-stage index lookup,
//! index merge, sampling, and virtual system views.
//!
//! The source enum is static; synchronous metadata is exposed through
//! [`ExecutorMeta`], while the asynchronous pull dispatches through
//! `match self` and boxes the selected variant future. The box keeps
//! debug-profile poll frames small enough for the default 2 MiB test stack;
//! it only moves the existing per-batch hand-off allocation, it does not add
//! a second one.

use core::{
  cell::RefCell,
  cmp::Ordering,
  mem::{size_of, transmute},
  pin::Pin,
  str::{from_utf8, from_utf8_unchecked},
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{
  ColId, Datum, JsonbDoc, JsonbRef, KeyBound, KeyRange, LockStrength, LockWait, OwnedBit,
  OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlDecimal, TableId, splitmix64,
};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_index::{
  Handle, HandleRef, IndexKeyBuf, IndexSpec, compile_expr_slice, encode_key_col_into,
};
use anydb_plan::{
  IndexMergePlan, SystemColumn,
  ir::ScanOrder,
  opt::order::{index_scan_order, pk_scan_order},
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use anydb_store::{SqlTxnHandle, TableStore};
use hio_exec::cold_stack;
use hipstr::{LocalHipByt, LocalHipStr};
use ihash::{HashMap, HashSet};
use itoa::Buffer;
use jiff::Timestamp;
use ordkey::prefix_end;
use uuid::Uuid;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, SharedColTy, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::{SysViewHostSpi, eval_row_async},
  expr::Predicate,
  operator::{ExecutorMeta, PhysExec},
  runtime_filter::probe::{
    ProbeFilterPred, prepare_scan_runtime_filters, probe_filter_matches_row,
  },
};

/// Renders a PostgreSQL-style `ctid` such as `(0,42)` without a heap allocation.
///
/// A practical row number fits the inline storage of `LocalHipStr`; the bytes
/// are ASCII by construction and no heap buffer is allocated.
#[inline]
pub(crate) fn ctid_text(row_no: u64) -> LocalHipStr<'static> {
  let mut digits = Buffer::new();
  let row = digits.format(row_no);
  let mut buf = [0_u8; 32];
  buf[..3].copy_from_slice(b"(0,");
  let end = 3 + row.len();
  buf[3..end].copy_from_slice(row.as_bytes());
  buf[end] = b')';
  // SAFETY: the buffer only contains the ASCII prefix, decimal digits and `)`.
  let text = unsafe { from_utf8_unchecked(&buf[..=end]) };
  let owned = LocalHipStr::from(text);
  if owned.is_inline() {
    // SAFETY: an inline payload owns its bytes and borrows nothing from `buf`.
    unsafe { transmute::<LocalHipStr<'_>, LocalHipStr<'static>>(owned) }
  } else {
    // An unusually long row number exceeds the inline capacity; copy it so the
    // returned value still outlives the stack buffer.
    LocalHipStr::from(text.to_owned())
  }
}

type KeyPair = (Vec<u8>, Vec<u8>);

include!("scan/chunks.rs");

include!("scan/registry.rs");

include!("scan/exec/source.rs");

include!("scan/exec/decode.rs");

include!("scan/exec/point.rs");

include!("scan/point_get.rs");

include!("scan/pk.rs");

include!("scan/lookup.rs");

include!("scan/index_merge.rs");

include!("scan/sample.rs");

include!("scan/table.rs");
