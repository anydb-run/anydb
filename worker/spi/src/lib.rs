//! Pure path-addressed `!Send` worker, trigger, D1-style SQL, and R2-style object contracts.

mod error;
mod event;
mod host;
mod http;
mod obj;
mod path;
mod sql;

pub use error::{WorkerErr, WorkerResult};
pub use event::{ErrorRecord, TriggerEvent, TriggerOutcome, TriggerSource};
pub use host::{DbHost, ErrorSink, FetchHost, ObjHost, SocketHost, SocketStream, SqlHost, SqlTx};
pub use http::{HeaderItem, WorkerMethod, WorkerQuota, WorkerReq, WorkerRes};
pub use obj::{
  BucketBindingSpec, ObjBody, ObjGetOpt, ObjGetRes, ObjInfo, ObjListOpt, ObjListRes, ObjOnlyIf,
  ObjPutMode, ObjPutOpt, ObjRange,
};
pub use path::FnPath;
pub use sql::{DbBindingSpec, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlVal};
