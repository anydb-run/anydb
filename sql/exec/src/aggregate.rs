//! Hash and streamed aggregation, two-stage finalization and grouping sets.

use core::{
  cmp::Ordering,
  mem::{size_of, take},
  slice::from_ref,
};
use std::collections::VecDeque;

use anydb_base::{
  Datum, OwnedDatum, SqlArray, SqlDecimal, SqlType, jsonb_build_array, jsonb_build_object,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use bigdecimal::{BigDecimal, RoundingMode};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet};
use smallvec::SmallVec;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, collect_all_async, encode_row_key_into_small, next_boxed},
};

include!("aggregate/part_1.rs");

include!("aggregate/part_2.rs");

include!("aggregate/part_3.rs");

include!("aggregate/part_4.rs");
