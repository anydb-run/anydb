//! Pure path-addressed `!Send` worker, trigger, D1-style SQL, and R2-style object contracts.

mod email;
mod engine;
mod error;
mod event;
mod host;
mod http;
mod obj;
mod path;
mod sql;

pub use email::{
  EmailBindingSpec, EmailBlobRef, InboundEmailAction, InboundEmailEvent, OutboundEmailReq,
  OutboundEmailRes,
};
pub use engine::{
  BundleLoader, EngineStats, EnvVarPair, ScheduledEvent, WorkerBundle, WorkerChunk,
  WorkerChunkKind, WorkerEngine, WorkerHost,
};
pub use error::{WorkerErr, WorkerResult};
pub use event::{ErrorRecord, TriggerEvent, TriggerOutcome};
pub use host::{
  DbHost, EmailBinding, ErrorSink, FetchHost, ObjHost, SocketHost, SocketStream, SqlHost, SqlTx,
};
pub use http::{HeaderItem, WorkerMethod, WorkerQuota, WorkerReq, WorkerRes};
pub use obj::{
  BucketBindingSpec, ObjBody, ObjGetOpt, ObjGetRes, ObjListOpt, ObjListRes, ObjOnlyIf, ObjPutOpt,
};
pub use path::FnPath;
pub use sql::{DbBindingSpec, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlVal};
