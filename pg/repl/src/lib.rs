//! PostgreSQL 19 bidirectional logical replication over TiKV CDC.
//!
//! The outbound half maps a TiKV commit timestamp to a monotonic PostgreSQL LSN,
//! reorders the data and metadata feeds in one `ResolvedTs` heap, and emits
//! `pgoutput` v1-v4 frames for a standard PostgreSQL 19 subscriber. The inbound
//! half consumes a standard publisher over [`anydb_pg_net::PgReplClient`] and
//! applies `pgoutput` messages with unchanged-TOAST preservation.
//!
//! [`PgReplService`] implements [`anydb_pg_spi::ReplHandlerSpi`], so `pg/server`
//! owns the socket and routes only replication commands here; the two crates
//! never depend on each other.
//!
//! ```text
//! TiKV CDC ──► ResolvedHeap ──► LsnTsoCodec ──► PgOutputMsg
//!                                                   │
//!                                        ReplHandlerSpi / pg/server
//!                                                   │
//! PostgreSQL 19 subscriber ◄── pgoutput v1-v4 ◄────┘
//! ```

// The issue pre-registers these dependencies for the storage/DDL adapters.
use anydb_ddl as _;
use anydb_fdl as _;

mod backend;
mod command;
mod error;
mod heap;
mod lsn;
mod pgoutput;
mod publisher;
mod service;
mod slot;
mod snapshot;
mod subscriber;

pub use backend::{
  ChangeBatch, EventKey, MAX_SLOT_BUFFER_LEN, MetaEvent, ReplBackend, ReplConfig, ReplIdentity,
  in_scope, parse_event_key,
};
pub use command::{
  CreateSlotReq, Origin, ReplCommand, SlotOption, StartOption, StartReplReq, parse,
};
pub use error::{Error, Result};
pub use heap::{HeapEntry, ResolvedHeap};
pub use lsn::{LsnTsoCodec, TSO_ORDER_BIT_CNT, TSO_ORDER_MASK, lsn_split, lsn_text, system_id};
pub use pgoutput::{
  EXTENSION_NAMESPACE, TRUNCATE_CASCADE, TRUNCATE_RESTART_IDENTITY, TypeAnnouncer,
  encode_row_cell_li, encode_value_li, extension_type_li, key_col_li, relation, stream_abort,
  truncate, tuple_data, tuple_data_mixed,
};
pub use publisher::{PgReplStream, StreamSetup, resume_text};
pub use service::PgReplService;
pub use slot::{SlotState, safe_point, service_id, slot_id, slot_key};
pub use snapshot::{SnapshotAction, SnapshotRecord, snapshot_key};
pub use subscriber::{
  InboundColumn, InboundRelation, InboundRow, InboundSink, InboundState, InboundValue,
  PgReplSubscriber, REPL_INBOUND_SOURCE, SlotCreated, SslMode, SubscriberCfg, SystemIdentity,
  decode_inbound_row, parse_text_copy_line, standby_status,
};
