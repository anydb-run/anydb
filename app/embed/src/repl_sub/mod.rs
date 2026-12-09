//! Inbound logical replication subscriber runner and local TiKV apply sink.

mod conn;
mod sink;
mod subscribe;

use core::{cell::RefCell, result::Result, time::Duration};
use std::{rc::Rc, str::from_utf8};

use anydb_base::{ColId, DatabaseId, OwnedDatum, TenantId};
use anydb_catalog::{GeneratedKind, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::AutoIdCache;
use anydb_fts::TiKvGinStore;
use anydb_index::Handle;
#[cfg(feature = "mock")]
use anydb_kv::MockCluster;
use anydb_kv::{KeyspaceCodec, TiKvClient};
use anydb_partition::PartValue;
use anydb_pg_proto::{DynamicOidMap, PgOutputVersion, encode_datum_text};
use anydb_pg_repl::{
  Error as ReplError, InboundRelation, InboundRow, InboundSink, PgReplSubscriber,
  REPL_INBOUND_SOURCE, Result as ReplResult, SslMode, SubscriberCfg, decode_inbound_row,
  parse_text_copy_line,
};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{Either, select, spawn_local, time::sleep};
use hio_sync::AbortToken;
use ihash::HashMap;
use log::{debug, warn};

use crate::{
  engine::{EngineCtx, SubscriptionEntry, TenantCatalog},
  sql::{
    dml_host::{coerce_for_column, col_pos_map, remap_row_if_needed},
    exec_bridge::{encode_pk_handle, handle_col, handle_of},
    util::unix_now_ms,
  },
  tier2::{GinDocAllocator, GinOp, GinWriteCtx, Tier2State, datum_to_part_value},
};

type WriteTarget = (TableMeta, TableStore, Handle, Vec<(ColId, OwnedDatum)>);

pub use conn::{ConnInfoSpec, parse_conninfo};
pub use sink::{EmbedInboundSink, InboundSinkStorage};
pub(crate) use subscribe::spawn_subscription;
