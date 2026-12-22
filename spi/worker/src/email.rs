//! Email Workers binding, inbound event and outbound send contracts.

use anydb_spi_tenant::TenantId;

use crate::http::HeaderItem;

/// Per-worker email binding injected into `env.<BINDING>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailBindingSpec {
  /// Environment binding name (for example `EMAIL` or `SEND_EMAIL`).
  pub binding: Box<str>,
  /// Allowed sender domains; empty denies every sender.
  pub allow_domain_li: Vec<Box<str>>,
  /// Maximum outbound messages accepted per invocation.
  pub max_send_per_call: u32,
}

/// Reference to one chunked raw email blob stored in `obj/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailBlobRef {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning account.
  pub account_id: u64,
  /// Mail message identifier.
  pub message_id: u64,
  /// Object key in `obj/`.
  pub object_key: Box<str>,
  /// Total object byte length.
  pub len: u64,
}

/// Inbound email event handed to `export default { async email(message, env, ctx) }`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundEmailEvent {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Ingested mail message identifier.
  pub message_id: u64,
  /// Envelope sender address.
  pub from: Box<str>,
  /// Envelope recipient address.
  pub to: Box<str>,
  /// Parsed message headers.
  pub header_li: Vec<HeaderItem>,
  /// Total raw message size.
  pub raw_size_byte: u64,
  /// Raw blob reference used by `message.raw` streaming reads.
  pub blob: EmailBlobRef,
  /// Causal trace identifier used for outbound replies.
  pub trace_id: u64,
  /// Causal hop depth of this inbound invocation.
  pub hop_depth: u8,
}

/// Structured action returned by an email handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundEmailAction {
  /// Accept and deliver the message.
  Accept,
  /// Forward to another recipient with optional extra headers.
  Forward {
    /// Destination envelope recipient.
    to: Box<str>,
    /// Extra headers appended to the forwarded message.
    header_li: Vec<HeaderItem>,
  },
  /// Reject the message with an SMTP reason.
  Reject {
    /// Human-readable rejection reason.
    reason: Box<str>,
  },
  /// Generate an auto-reply message.
  Reply {
    /// Raw RFC 5322 reply bytes.
    body: Vec<u8>,
  },
  /// Store into an AnyDB mailbox instead of forwarding.
  Store {
    /// Optional target mailbox local part override.
    mailbox: Option<Box<str>>,
  },
}

/// Outbound email submission request from an in-process email binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundEmailReq {
  /// Envelope sender address.
  pub from: Box<str>,
  /// Comma-separated or single envelope recipient list.
  pub to: Box<str>,
  /// Optional subject header.
  pub subject: Box<str>,
  /// Raw body bytes.
  pub body: Vec<u8>,
  /// Optional explicit RFC headers.
  pub header_li: Vec<HeaderItem>,
}

/// Result of one outbound email submission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboundEmailRes {
  /// Newly stored `mail_message` id.
  pub message_id: u64,
  /// Newly created `mail_outbox` id.
  pub outbox_id: u64,
  /// Number of recipients accepted.
  pub accepted: u32,
}
