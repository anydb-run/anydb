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

use anydb_base::{ColId, DatabaseId, OrgId, SqlType, strinc};
use anydb_catalog::SYS_STATS;
use anydb_index::IndexSpec;
use anydb_kv::{AnalyzeRun, CoprClient, KvClient, TiKvClient};
use anydb_kv_proto::tipb;
use anydb_plan::opt::{AnalyzeKind, AnalyzePlan, Histogram};
use anydb_sql_dialect::SqlDialect;
use anydb_store::{SqlTxn, TableStore};
use anydb_tuple::{KeyDatum, decode as decode_key_datum, encode_i64};
use hio::sync::Mutex;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, IHasher};
use prost::Message as _;

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::ExecutorMeta,
};

include!("analyze/sketch.rs");

include!("analyze/decode.rs");
