//! Pure path-addressed `!Send` worker, trigger, D1-style SQL, and R2-style object contracts.

#![forbid(unsafe_code)]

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

pub use email::{
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, EmailBindingSpec, EmailBlobRef, InboundEmailAction,
  InboundEmailEvent, OutboundEmailReq, OutboundEmailRes,
};
pub use engine::{
  BundleLoader, EngineStats, EnvVarPair, ScheduledEvent, WorkerBundle, WorkerChunk,
  WorkerChunkKind, WorkerEngine, WorkerHost,
};
pub use error::{WorkerErr, WorkerResult};
pub use event::{ErrorRecord, TriggerEvent, TriggerOutcome};
pub use frame::{MagicFrameErr, decode_magic_frame, encode_magic_frame};
pub use host::{
  EmailBinding, ErrorSink, FetchHost, ObjHost, SocketHost, SocketStream, SqlHost, SqlTx,
};
pub use http::{HeaderItem, WorkerMethod, WorkerQuota, WorkerReq, WorkerRes};
pub use obj::{
  BucketBindingSpec, ObjBody, ObjGetOpt, ObjGetRes, ObjListOpt, ObjListRes, ObjOnlyIf, ObjPutOpt,
};
pub use path::{FnPath, validate_rel_key};
pub use sql::{DbBindingSpec, SqlMeta, SqlRes, SqlStmt};
