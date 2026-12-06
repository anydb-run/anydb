//! TiKV-native `ANALYZE` sampling and `SYS_STATS` publication.
//!
//! TiKV serves statistics through `REQ_TYPE_ANALYZE` (104) rather than a DAG.
//! The executor constructs the native `tipb::AnalyzeReq` / `AnalyzeColumnsReq`
//! envelope, samples table ranges, decodes the histogram and FM-sketch payload
//! and writes the result into the reserved `SYS_STATS` table. Statistics jobs
//! always request `internal_stats` accounting and set `not_fill_cache`, so a
//! bulk sample never evicts user data from the TiKV block cache.

use core::{hash::Hasher, str::from_utf8};
use std::{rc::Rc, time::Instant};

use anydb_base::{ColId, DatabaseId, OwnedDatum, SqlType, TenantId, strinc};
use anydb_catalog::SYS_STATS;
use anydb_index::{IndexEntry, IndexSpec, ScalarValue, compile_expr};
use anydb_kv::{AnalyzeRun, CoprClient, KvBackend, KvClient, KvIdentity, ReadMode, ScanReq};
use anydb_kv_proto::tipb;
use anydb_plan::opt::{AnalyzeKind, AnalyzePlan, Histogram};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use anydb_tuple::{KeyDatum, decode as decode_key_datum, encode_i64};
use hio::sync::Mutex;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, IHasher};
use prost::Message as _;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::datum_text,
  operator::ExecutorMeta,
  runtime_filter::canonical_encode,
};

include!("analyze/part_1.rs");

include!("analyze/part_2.rs");
