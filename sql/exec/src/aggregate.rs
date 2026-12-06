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
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};
use smallvec::SmallVec;
use zmij::Buffer as ZmijBuffer;

use crate::{
  chunk::{DataChunk, DataRow, ensure_work_mem, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, collect_all_async, encode_row_key_into_small, next_boxed},
  spill::{MemSpillDevice, RunFilterKind, SpillBackend, SpillManager},
};

include!("aggregate/state.rs");

include!("aggregate/finalize.rs");

include!("aggregate/partial.rs");

include!("aggregate/hash.rs");

include!("aggregate/spill.rs");
