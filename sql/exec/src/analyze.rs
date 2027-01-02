//! Local `ANALYZE` sampling and `SYS_STATS` publication.
//!
//! Computes column histograms, adaptive NDV estimates and top-N heavy hitters
//! by scanning the table or index directly through [`TableStore`] / [`SqlTxn`]
//! and persists the result into the reserved `SYS_STATS` table.

use core::{hash::Hash, num::NonZeroUsize, slice};
use std::borrow::Cow;

use anydb_alg_base::common_prefix::common_prefix_len;
use anydb_base::{DatabaseId, Datum, OrgId, OwnedDatum};
use anydb_catalog::{SYS_STATS, table_prefix_with};
use anydb_index::IndexSpec;
use anydb_plan::{
  opt::{AnalyzePlan, stat::numeric_frequencies},
  stats::{
    AnalyzeColumnResp, AnalyzeResp, Distribution, NdvSketch, frequency_key, try_encode_sample,
  },
};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxnHandle, TableStore, encode_v2_col};
use anydb_tuple::{BYTEA_TAG, KeyDatum, RowKeyAad, decode_key, key_datum_len};
use equi_depth::Histogram;
use ihash::{HashMap, HashMapExt, hash64};
use ord_histogram::compact_counts;
use ordkey::prefix_end;

use crate::{
  chunk::{DataChunk, row_work_mem_byte},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::{ExecutorMeta, effective_work_mem},
};

include!("analyze/exec.rs");

include!("analyze/sample.rs");
