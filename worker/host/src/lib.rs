//! Per-core `!Send` host capability implementations built on `hio`.

#![forbid(unsafe_code)]

mod bridge;
mod egress;
mod email;
mod email_mime;
mod fetch;
mod obj_cache;
mod rt;
mod secret;
mod socket;
mod valkey;

pub use anydb_worker_trigger::SysErrorSink as KvErrorSink;
pub use bridge::{ObjHostAdapter, ObjR2Meta};
pub use chunk_aead::Zeroizing;
pub use egress::{EgressDeadline, EgressPolicy};
pub use email::{
  EmailHostAdapter, InboundEventOpts, collect_outbound_recipients, should_suppress_auto_reply,
  validate_raw_mime_bytes,
};
pub use email_mime::{
  BuiltMimeMessage, EmailAddress, EmailAttachment, EmailAttachmentDisposition, EmailMessageBuilder,
  EmailReplyMessageBuilder, reject_ctl_or_nul, validate_rfc5322_header_name,
};
pub use fetch::HioFetchHost;
pub use secret::{
  WORKER_SECRET_TABLE_ID, WorkerSecretCache, WorkerSecretCdcBatch, WorkerSecretKeyring,
  WorkerSecretSnapshot, fetch_secret_cdc_batch, fetch_worker_secrets, open_worker_secret,
  seal_worker_secret, worker_secret_scope_key,
};
pub use socket::{HioSocketHost, HioSocketStream, interleave_addrs_rfc8305};
pub use valkey::{ValkeyBindingTable, validate_valkey_cmd, validate_valkey_pipeline};
