//! Local `ANALYZE` sampling and `SYS_STATS` publication.
//!
//! Computes column histograms, adaptive NDV estimates and top-N heavy hitters
//! by scanning the table or index directly through [`TableStore`] / [`SqlTxn`]
//! and persists the result into the reserved `SYS_STATS` table.

use core::{hash::Hash, num::NonZeroUsize, slice};
use std::{borrow::Cow, rc::Rc};

use anydb_base::{DatabaseId, Datum, OrgId, OwnedDatum, SqlType, strinc};
use anydb_catalog::SYS_STATS;
use anydb_index::IndexSpec;
use anydb_kv_spi::KvStore;
use anydb_plan::{
  opt::{AnalyzePlan, stat::numeric_frequencies},
  stats::{AnalyzeColumnResp, AnalyzeResp, Distribution, encode_sample, frequency_key},
};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore, encode_v2_col};
use anydb_tuple::{BYTEA_TAG, KeyDatum, RowKeyAad, decode_key, encode_i64, key_datum_len};
use equi_depth::Histogram;
use hio_sync::Mutex;
use ihash::{HashMap, HashMapExt, hash64};
use ord_histogram::{compact_counts, retain_frequent};
use sampled_ndv::Sketch;

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::ExecutorMeta,
};

include!("analyze/exec.rs");

include!("analyze/sample.rs");
