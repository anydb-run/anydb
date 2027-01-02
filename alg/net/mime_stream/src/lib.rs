#![cfg_attr(docsrs, feature(doc_cfg))]

mod builder;
mod dot;
mod error;
mod header;
mod multipart_form;
mod parser;
mod rfc2047;

pub(crate) const MAX_BOUNDARY_LWS_BYTE: usize = 128;

pub use builder::MailBuilder;
pub use dot::{DotStep, DotStuffer, DotUnstuffer};
pub use error::{Error, Result};
pub use multipart_form::{
  DEFAULT_MAX_FORM_PART_COUNT, DEFAULT_MAX_FORM_TEXT_BYTE, FormEvent, FormFileMeta,
  MultipartFormCfg, MultipartFormErr, MultipartFormParser, MultipartFormSink,
  parse_multipart_form_boundary,
};
pub use parser::{
  AttachmentMeta, DEFAULT_MAX_HEADER_LINE_BYTE, DEFAULT_MAX_HEADER_TOTAL_BYTE,
  DEFAULT_MAX_NEST_DEPTH, DEFAULT_MAX_SNIPPET_BYTE, MimeParser, ParsedMail, ParserCfg,
};
pub use rfc2047::decode_rfc2047;
