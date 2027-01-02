//! Pure path-addressed `!Send` worker, trigger, D1-style SQL, and R2-style object contracts.

#![forbid(unsafe_code)]

mod binding;
mod email;
mod engine;
mod error;
mod event;
mod frame;
mod host;
mod http;
mod obj;
mod path;
mod sql;
mod valkey;
pub mod valkey_wire;

pub use anydb_spi_obj::{PutCond, RangeSpec};
pub use binding::{
  BindingScope, MAX_VALKEY_DB, MAX_VALKEY_PREFIX_LEN, WorkerBindingSpec, validate_binding_specs,
  validate_valkey_binding_spec,
};
pub use email::{
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, EmailBindingSpec, EmailBlobRef, InboundEmailAction,
  InboundEmailEvent, OutboundEmailReq, OutboundEmailRes,
};
pub use engine::{
  BundleLoader, EngineStats, EnvVarPair, ScheduledEvent, ValkeyBindingSpec, WorkerBundle,
  WorkerChunk, WorkerChunkKind, WorkerEngine, WorkerHost,
};
pub use error::{WorkerErr, WorkerResult};
pub use event::{ErrorRecord, TriggerEvent, TriggerOutcome};
pub use frame::{MagicFrameErr, decode_magic_frame, encode_magic_frame};
pub use host::{
  EmailBinding, ErrorSink, FetchHost, ObjHost, SocketHost, SocketStream, SqlHost, SqlTx, ValkeyHost,
};
pub use http::{HeaderItem, WorkerMethod, WorkerQuota, WorkerReq, WorkerRes};
pub use obj::{
  BucketBindingSpec, ObjBody, ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjGetRes, ObjHttpMeta,
  ObjListExOpt, ObjListExRes, ObjListOpt, ObjListRes, ObjOnlyIf, ObjPutExOpt, ObjPutOpt,
  ObjRichMeta,
};
pub use path::{FnPath, validate_rel_key};
pub use sql::{
  DbBindingSpec, SqlColInfo, SqlFlatSink, SqlMeta, SqlRes, SqlRowSink, SqlStmt, SqlStmtRef,
};
pub use valkey::{ValkeyCmd, ValkeyValue};
