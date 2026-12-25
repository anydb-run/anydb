//! Asynchronous `ObjStore` staging spool and streaming `DeliverTx` definitions (`ML13`, `RV38_01`).

use core::{cell::RefCell, fmt, mem::take};
use std::{net::SocketAddr, rc::Rc};

use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use mime_stream::MimeParser;

use crate::{
  arf::MemReservation,
  auth::MailPrincipal,
  error::{Error, Result},
  route::MailRouteCtx,
};

pub(crate) struct ObjSpool {
  prefix: String,
  next_idx: u32,
  chunk_keys: Vec<ObjKey>,
  orphan_queue: Rc<RefCell<Vec<ObjKey>>>,
}

impl ObjSpool {
  pub(crate) fn create(orphan_queue: Rc<RefCell<Vec<ObjKey>>>) -> Result<Self> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(|_| Error::Config("os entropy failure for mail spool"))?;
    let mut prefix = String::with_capacity(32);
    for b in nonce {
      use core::fmt::Write as _;
      let _ = write!(prefix, "{b:02x}");
    }
    Ok(Self {
      prefix,
      next_idx: 0,
      chunk_keys: Vec::new(),
      orphan_queue,
    })
  }

  pub(crate) async fn put_chunk<O: ObjStore>(&mut self, obj: &O, data: &[u8]) -> Result<()> {
    let idx = self.next_idx;
    self.next_idx = self.next_idx.saturating_add(1);
    let key_text = format!("mail/spool/{}/{idx:06}", self.prefix);
    let key = ObjKey::parse(&key_text)?;
    let _ = obj.put(&key, data, PutCond::if_absent()).await?;
    self.chunk_keys.push(key);
    Ok(())
  }

  pub(crate) async fn read_into<O: ObjStore>(&self, obj: &O, out: &mut Vec<u8>) -> Result<()> {
    for key in &self.chunk_keys {
      let data = obj.get(key).await?.data;
      out.extend_from_slice(&data);
    }
    Ok(())
  }

  pub(crate) async fn cleanup_async<O: ObjStore>(&mut self, obj: &O) {
    let keys = take(&mut self.chunk_keys);
    for key in keys {
      let _ = obj.delete(&key).await;
    }
  }
}

impl Drop for ObjSpool {
  fn drop(&mut self) {
    if !self.chunk_keys.is_empty() {
      let mut q = self.orphan_queue.borrow_mut();
      q.append(&mut self.chunk_keys);
    }
  }
}

/// Active SMTP DATA transaction mode.
#[derive(Debug, Clone)]
pub enum DeliverMode {
  /// Port 25 inbound delivery.
  Inbound {
    /// Client peer address.
    peer: SocketAddr,
    /// Client EHLO name.
    helo: String,
    /// Envelope sender.
    sender: String,
    /// Accepted recipients with routing contexts.
    rcpt_li: Vec<(String, MailRouteCtx)>,
    /// Whether TLS was active.
    tls_used: bool,
  },
  /// Port 465/587 authenticated submission.
  Submit {
    /// Client peer address.
    peer: SocketAddr,
    /// Client EHLO name.
    helo: String,
    /// Envelope sender.
    sender: String,
    /// Accepted recipients.
    rcpt_li: Vec<String>,
    /// Authenticated principal.
    principal: MailPrincipal,
    /// Whether TLS was active.
    tls_used: bool,
  },
}

/// Streaming transaction buffer for one DATA command (`ML13`, `RV38_01`).
pub struct DeliverTx {
  /// Transaction mode and envelope metadata.
  pub mode: DeliverMode,
  /// Inline tail buffer bounded at `<= INLINE_SPOOL_CAP_BYTE` when using async `ObjStore` spill.
  pub buf: Vec<u8>,
  pub(crate) spool: Option<ObjSpool>,
  pub(crate) total_len: usize,
  pub(crate) parser: Option<MimeParser>,
  pub(crate) mem_res: Option<MemReservation>,
  pub(crate) hop_depth: u8,
}

impl fmt::Debug for DeliverTx {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("DeliverTx")
      .field("mode", &self.mode)
      .field("total_len", &self.total_len)
      .field("spilled", &self.spool.is_some())
      .field("hop_depth", &self.hop_depth)
      .finish()
  }
}

impl DeliverTx {
  /// Overrides the causal hop depth propagated into forwards/outbox/worker events (`ML19`).
  #[must_use]
  pub const fn with_hop_depth(mut self, hop_depth: u8) -> Self {
    self.hop_depth = hop_depth;
    self
  }

  /// Returns true once buffered payload spilled asynchronously into `ObjStore` staging chunks.
  #[must_use]
  pub const fn is_spilled(&self) -> bool {
    self.spool.is_some()
  }

  /// Returns total accumulated raw message byte count.
  #[must_use]
  pub const fn total_len(&self) -> usize {
    self.total_len
  }
}

/// Inbound transaction start request.
pub struct InboundTxReq<'a> {
  /// Client peer address.
  pub peer: SocketAddr,
  /// Client EHLO name.
  pub helo: &'a str,
  /// Envelope sender.
  pub sender: &'a str,
  /// Accepted recipients with routing contexts.
  pub rcpt_li: Vec<(String, MailRouteCtx)>,
  /// Whether TLS was active.
  pub tls_used: bool,
}

/// Submission transaction start request.
pub struct SubmitTxReq<'a> {
  /// Client peer address.
  pub peer: SocketAddr,
  /// Client EHLO name.
  pub helo: &'a str,
  /// Envelope sender.
  pub sender: &'a str,
  /// Accepted recipients.
  pub rcpt_li: Vec<String>,
  /// Authenticated principal.
  pub principal: MailPrincipal,
  /// Whether TLS was active.
  pub tls_used: bool,
}
