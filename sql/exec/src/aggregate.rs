//! Hash and streamed aggregation, two-stage finalization and grouping sets.

use core::{
  cmp::Ordering,
  future::Future,
  mem::{replace, size_of, take},
  pin::Pin,
  slice::from_ref,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{
  Datum, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, SqlType, jsonb_build_array,
  jsonb_build_object,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};
use smallvec::SmallVec;
use zmij::Buffer as ZmijBuffer;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, encode_row_key_into_small, next_boxed},
  spill::{HioSpillDevice, RunFilterKind, SpillBackend, SpillManager, context_spill},
};

/// Boxed future of one recursive spilled-output pull.
type SpillFut<'a> = Pin<Box<dyn Future<Output = Result<Option<DataChunk>>> + 'a>>;

/// Factory producing one recursive overflow spill stage.
type SpillFactory = Rc<dyn Fn() -> SpillManager<SpillBackend>>;

include!("aggregate/state.rs");

include!("aggregate/finalize.rs");

include!("aggregate/distinct.rs");

include!("aggregate/partial.rs");

include!("aggregate/hash.rs");

include!("aggregate/spill_output.rs");

include!("aggregate/spill.rs");
