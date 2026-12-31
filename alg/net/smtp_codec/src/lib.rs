//! Pure no-IO `no_std` RFC 5321/4616 SMTP command, envelope, address, and reply codec.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

mod addr;
#[cfg(feature = "auth")]
mod auth;
mod cmd;
mod header;
mod line;
mod mail;
mod raw_mime;
mod reply;
mod route;

pub use addr::{
  MAX_ADDR_BYTE, MAX_DOMAIN_BYTE, MAX_LOCAL_BYTE, is_valid_domain_or_literal, is_valid_mailbox,
  normalize_domain, split_email_domain, split_mailbox_norm,
};
#[cfg(feature = "auth")]
#[cfg_attr(docsrs, doc(cfg(feature = "auth")))]
pub use auth::{MAX_AUTH_B64_LEN, decode_auth_plain, decode_b64_raw};
pub use cmd::{
  MAX_CMD_LINE_BYTE, MailParamErr, extract_size_param, has_rcpt_params, parse_cmd_line,
  parse_cmd_line_with_limit, parse_envelope_addr, parse_mail_params,
};
pub use header::{
  HeaderField, TopHeaderIter, has_ctl_or_nul, is_valid_rfc5322_header_name, reject_ctl_or_nul,
  validate_raw_mime, validate_rfc5322_header_name,
};
pub use mail::{
  AutoReplyHeaders, collect_csv_mailbox_norm, extract_header_mailbox, should_suppress_auto_reply,
  should_suppress_auto_reply_iter, should_suppress_auto_reply_raw, split_csv_respecting_quotes,
};
pub use raw_mime::{
  ENVELOPE_BCC_HEADER, RAW_MIME_MARKER_HEADER, RawSenderDomain, collect_outbound_recipients,
  collect_raw_sender_domains, is_outbound_recipient_header, is_reserved_raw_mime_header,
  reject_reserved_raw_mime_headers,
};
pub use reply::{
  EhloCaps, ehlo_has_starttls, format_reply_line, normalize_deliver_err_code, normalize_perm_code,
  normalize_temp_code, parse_ehlo_caps, parse_reply_code, sanitize_reply_msg,
};
pub use route::{
  MAX_ROUTE_CYCLE_DEPTH, ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX, route_matches,
};
