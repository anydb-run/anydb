//! SMTP protocol trait implementations (`SmtpAuthSpi`, `SmtpRouteSpi`, `SmtpDeliverSpi`, `SmtpOutboundSpi`).

#[cfg(feature = "send")]
use std::net::IpAddr;
#[cfg(any(feature = "recv", feature = "send"))]
use std::net::SocketAddr;
use std::result::Result as StdResult;

use anydb_mail_core::Error as MailCoreErr;
#[cfg(feature = "recv")]
use anydb_mail_core::current_ms;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_proto::EventEmitSpi;

use crate::{
  DeliverTx, Error, InboundAuthSpi, InboundWorkerSpi, MailServer, MailUsageSink,
  util::sanitize_header_value,
};
#[cfg(feature = "send")]
use crate::{MailPrincipal, MailSourcePicker};
#[cfg(feature = "recv")]
use crate::{MailRouteCtx, RouteOutcome};

#[cfg(feature = "send")]
impl<S, O, E, V, U, W> hio_smtp::SmtpAuthSpi for MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: InboundWorkerSpi,
{
  type Principal = MailPrincipal;
  type Err = Error;

  async fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> StdResult<Option<Self::Principal>, Self::Err> {
    self.authenticate(host, user, pass).await
  }
}

#[cfg(feature = "recv")]
impl<S, O, E, V, U, W> hio_smtp::SmtpRouteSpi for MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: InboundWorkerSpi,
{
  type RouteCtx = MailRouteCtx;
  type Err = Error;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
  ) -> StdResult<hio_smtp::EnvelopeVerdict, Self::Err> {
    Ok(hio_smtp::EnvelopeVerdict::Accept)
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    rcpt: &str,
  ) -> StdResult<hio_smtp::RouteDecision<Self::RouteCtx>, Self::Err> {
    let now_ms = current_ms();
    match self.route_recipient(rcpt, now_ms).await? {
      RouteOutcome::Accept(ctx) => Ok(hio_smtp::RouteDecision::Accept(ctx)),
      RouteOutcome::TempFail { code, msg } => Ok(hio_smtp::RouteDecision::TempFail { code, msg }),
      RouteOutcome::PermFail { code, msg } => Ok(hio_smtp::RouteDecision::PermFail { code, msg }),
    }
  }
}

impl<S, O, E, V, U, W> hio_smtp::SmtpDeliverSpi for MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: InboundWorkerSpi,
{
  type Tx = DeliverTx;
  type Err = Error;
  #[cfg(feature = "recv")]
  type RouteCtx = MailRouteCtx;
  #[cfg(feature = "send")]
  type Principal = MailPrincipal;

  #[cfg(feature = "recv")]
  async fn begin_inbound(
    &self,
    meta: &hio_smtp::InboundMeta<Self::RouteCtx>,
  ) -> StdResult<Self::Tx, Self::Err> {
    let rcpt_li = meta
      .rcpt_li
      .iter()
      .map(|(rcpt, ctx)| (rcpt.clone(), ctx.clone()))
      .collect();
    Ok(self.begin_inbound_tx(crate::InboundTxReq {
      peer: meta.peer,
      helo: &meta.ehlo,
      sender: &meta.sender,
      rcpt_li,
      tls_used: meta.tls_used,
    }))
  }

  #[cfg(feature = "send")]
  async fn begin_submit(
    &self,
    meta: &hio_smtp::SubmitMeta<Self::Principal>,
  ) -> StdResult<Self::Tx, Self::Err> {
    self.check_send_gate(&meta.principal).await?;
    Ok(self.begin_submit_tx(crate::SubmitTxReq {
      peer: meta.peer,
      helo: &meta.ehlo,
      sender: &meta.sender,
      rcpt_li: meta.rcpt_li.clone(),
      principal: meta.principal.clone(),
      tls_used: meta.tls_used,
    }))
  }

  #[cfg(feature = "send")]
  async fn check_submit_sender(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    principal: &Self::Principal,
    sender: &str,
  ) -> StdResult<hio_smtp::EnvelopeVerdict, Self::Err> {
    match self.verify_submit_sender_addr(principal, sender).await {
      Ok(()) => Ok(hio_smtp::EnvelopeVerdict::Accept),
      Err(Error::PermissionDenied | Error::Mail(MailCoreErr::PermissionDenied)) => {
        Ok(hio_smtp::EnvelopeVerdict::PermFail {
          code: 553,
          msg: "5.7.1 Sender address not owned by authenticated user".to_owned(),
        })
      }
      Err(err) => Err(err),
    }
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> StdResult<(), Self::Err> {
    self.append_chunk_async(tx, chunk).await
  }

  async fn commit(&self, tx: Self::Tx) -> StdResult<hio_smtp::DeliverReply, Self::Err> {
    let queue_id = self.commit_tx(tx).await?;
    Ok(hio_smtp::DeliverReply::queued(queue_id))
  }

  async fn abort(&self, tx: Self::Tx) {
    self.abort_tx_async(tx).await;
  }

  fn map_deliver_err(&self, err: &Self::Err) -> (u16, String) {
    match err {
      Error::PermissionDenied => (550, "5.7.1 sender or identity policy denied".to_owned()),
      Error::DmarcRejected => (550, "5.7.1 rejected by DMARC policy".to_owned()),
      Error::LoopDepthExceeded | Error::Mail(MailCoreErr::LoopDepthExceeded) => {
        (550, "5.4.6 routing loop or hop depth exceeded".to_owned())
      }
      Error::WorkerRejected(reason) => {
        let cleaned = sanitize_header_value(reason.trim());
        let msg = if cleaned.is_empty() {
          "5.7.1 rejected by route worker".to_owned()
        } else if cleaned.starts_with("5.7.1 ") || cleaned.starts_with("5.") {
          cleaned
        } else {
          format!("5.7.1 {cleaned}")
        };
        (550, msg)
      }
      Error::TooLarge => (552, "5.3.4 message exceeds size or buffer limit".to_owned()),
      Error::QuotaExceeded | Error::Mail(MailCoreErr::QuotaExceeded) => {
        (550, "5.7.1 daily send or storage quota exceeded".to_owned())
      }
      Error::Suppressed | Error::Mail(MailCoreErr::Suppressed) => {
        (550, "5.1.1 recipient address suppressed".to_owned())
      }
      Error::TempError(reason) => (451, format!("4.3.0 {reason}")),
      other => (451, format!("4.3.0 {other}")),
    }
  }
}

#[cfg(feature = "send")]
impl<S, O, E, V, U, W> hio_smtp::SmtpOutboundSpi for MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: InboundWorkerSpi,
{
  type Picker = MailSourcePicker<S, O>;
  type Err = Error;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> StdResult<String, Self::Err> {
    self.try_outbound_helo_host(src_ip, sender_domain)
  }

  async fn dkim_key(
    &self,
    sender_domain: &str,
  ) -> StdResult<Vec<hio_smtp::DkimSignMaterial>, Self::Err> {
    self.outbound_dkim_key(sender_domain).await
  }
}
