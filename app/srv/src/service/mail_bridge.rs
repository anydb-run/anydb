//! Tenant-plane mail bridge adapting SMTP auth, routing, and delivery to per-core storage.

use core::result::Result as CoreResult;
use std::{net::SocketAddr, rc::Rc};

use anydb_mail_core::{DkimKeyring, MailPlane};
use anydb_mail_server::{MailServer, MailServerConfig};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_tenant::TenantPlane;
use hio_smtp::{
  DeliverReply, EnvelopeVerdict, InboundMeta, RouteDecision, SmtpAuthSpi, SmtpDeliverSpi,
  SmtpRouteSpi, SubmitMeta,
};

use super::{InboundTenantPrep, TenantPlaneEmitter, map_mail_kv_err, prepare_inbound_tenants};
use crate::error::{Error, Result};

type BridgeMailServer<B, O> = MailServer<B, O, TenantPlaneEmitter<B>>;

pub(super) struct TenantMailBridge<B: KvStore + CdcSource + Clone, O: ObjStore> {
  mail: BridgeMailServer<B, O>,
  tenant: Rc<TenantPlane<B>>,
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpAuthSpi for TenantMailBridge<B, O> {
  type Principal = <BridgeMailServer<B, O> as SmtpAuthSpi>::Principal;
  type Err = anydb_mail_server::Error;
  async fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> CoreResult<Option<Self::Principal>, Self::Err> {
    self.mail.verify(host, user, pass).await
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpRouteSpi for TenantMailBridge<B, O> {
  type RouteCtx = <BridgeMailServer<B, O> as SmtpRouteSpi>::RouteCtx;
  type Err = anydb_mail_server::Error;
  async fn check_mail_from(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
  ) -> CoreResult<EnvelopeVerdict, Self::Err> {
    self.mail.check_mail_from(peer, ehlo, sender).await
  }
  async fn check_rcpt_to(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
    rcpt: &str,
  ) -> CoreResult<RouteDecision<Self::RouteCtx>, Self::Err> {
    self.mail.check_rcpt_to(peer, ehlo, sender, rcpt).await
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpDeliverSpi for TenantMailBridge<B, O> {
  type Tx = <BridgeMailServer<B, O> as SmtpDeliverSpi>::Tx;
  type Err = anydb_mail_server::Error;
  type RouteCtx = <BridgeMailServer<B, O> as SmtpDeliverSpi>::RouteCtx;
  type Principal = <BridgeMailServer<B, O> as SmtpDeliverSpi>::Principal;

  async fn begin_inbound(
    &self,
    meta: &InboundMeta<Self::RouteCtx>,
  ) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(map_mail_kv_err)?;
    prepare_inbound_tenants(
      &*self.tenant,
      meta.rcpt_li.iter().map(|(_, ctx)| ctx.tenant_id),
    )
    .await?;
    self.mail.begin_inbound(meta).await
  }
  async fn begin_submit(
    &self,
    meta: &SubmitMeta<Self::Principal>,
  ) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(map_mail_kv_err)?;
    self
      .tenant
      .prepare_tenant_id(meta.principal.tenant_id)
      .await?;
    self.mail.begin_submit(meta).await
  }
  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> CoreResult<(), Self::Err> {
    self.mail.write_chunk(tx, chunk).await
  }
  async fn commit(&self, tx: Self::Tx) -> CoreResult<DeliverReply, Self::Err> {
    self.mail.commit(tx).await
  }
  async fn abort(&self, tx: Self::Tx) {
    self.mail.abort(tx).await
  }
}

pub(super) fn build_mail_bridge<B: KvStore + CdcSource + Clone, O: ObjStore>(
  backend: B,
  obj: O,
  mail_cfg: &MailServerConfig,
  dkim_keyring: DkimKeyring,
) -> Result<Rc<TenantMailBridge<B, O>>> {
  if dkim_keyring.active_ver().is_none() {
    return Err(Error::Invalid(String::from(
      "mail service requires a non-empty DkimKeyring",
    )));
  }
  let bucket_resource_id = mail_cfg
    .bucket_resource_id
    .filter(|&id| id > 0)
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "mail service requires a non-zero bucket_resource_id",
      ))
    })?;
  let tenant = Rc::new(
    TenantPlane::new(backend.clone())
      .map_err(|err| Error::Invalid(format!("mail tenant plane init failed: {err}")))?,
  );
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?
    .with_dkim_keyring(dkim_keyring);
  let mail = MailServer::try_with_parts(
    plane,
    mail_cfg.clone(),
    TenantPlaneEmitter(Rc::clone(&tenant)),
  )
  .and_then(|srv| srv.try_with_bucket_resource_id(bucket_resource_id))
  .map_err(|err| Error::Invalid(format!("mail server init failed: {err}")))?;
  Ok(Rc::new(TenantMailBridge { mail, tenant }))
}
