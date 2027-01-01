//! TLS certificate store resolution and background CDC/disk watch helpers for SMTP listeners.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::DkimKeyring;
use anydb_mail_server::{
  Error as MailServerError, MailCertStore, MailServerConfig, cert::MailCertDiskWatch,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use hio_cert::{CertStore, CertStoreCfg, SystemClock};
use hio_exec::{Either, JoinHandle, cold_pin, select, spawn_local};
use hio_smtp::ServerRole;
use log::warn;
use sd_reload::DrainGate;

use super::super::{
  mail_cert_cdc::{
    MailCertWatchOpt, install_rustls_pair_check, probe_cert_index, warm_load_all_tenant_certs,
    watch_mail_cert_cdc,
  },
  wait_stop_or_drain,
};
use crate::error::{Error, Result};

pub(super) type MailTlsStore = CertStore<MailCertStore, SystemClock>;
type MailTlsBundle = (MailCertStore, MailTlsStore, Option<MailCertDiskWatch>);
pub(super) type MailTlsWatch<B> = (Option<MailTlsStore>, Option<MailCertWatchOpt<B>>);

async fn has_tls_cert_store_rows<B: KvStore>(backend: &B) -> bool {
  // Unknown index state keeps the cert store active so warm-load can backfill it.
  probe_cert_index(backend).await.unwrap_or(true)
}

fn probe_db_cert_store<B: KvStore>(backend: &B) -> bool {
  let mut fut = pin!(has_tls_cert_store_rows(backend));
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(has_rows) => has_rows,
    // Async storage backends cannot drain synchronously here; keep `MailCertStore`
    // and `watch_mail_cert_cdc` active so warm-load/CDC populates SNI certs.
    Poll::Pending => true,
  }
}

fn trim_opt(val: Option<&str>) -> Option<&str> {
  val.map(str::trim).filter(|s| !s.is_empty())
}

fn init_cert_store(store: MailCertStore) -> (MailCertStore, CertStore<MailCertStore, SystemClock>) {
  install_rustls_pair_check(&store);
  // Mail SNI loads are in-memory and CDC can add a wildcard row at any time.
  // A negative answer cached for a sibling host cannot be purged by wildcard
  // invalidation, so keep negative caching disabled for these listeners.
  let cfg = CertStoreCfg::default().with_max_neg_cnt(0);
  let tls_store = CertStore::new(store.clone(), SystemClock, cfg);
  (store, tls_store)
}

fn resolve_mail_tls_cfg(
  mail_cfg: &MailServerConfig,
  role: ServerRole,
  port: u16,
  db_cert_store_enabled: bool,
) -> Result<Option<MailTlsBundle>> {
  let disk_watch = match (
    trim_opt(mail_cfg.tls_cert_path.as_deref()),
    trim_opt(mail_cfg.tls_key_path.as_deref()),
  ) {
    (Some(c), Some(k)) => Some(MailCertDiskWatch::new(c, k)),
    (None, None) => None,
    _ => {
      return Err(Error::Invalid(format!(
        "smtp port {port} requires both tls_cert_path and tls_key_path"
      )));
    }
  };
  if let Some(snapshot) = mail_cfg.tls_cert_snapshot.as_ref() {
    let (store, tls_store) = init_cert_store(
      MailCertStore::try_from_pem(snapshot.cert_pem.clone(), snapshot.key_pem.clone())
        .map_err(|err| Error::Invalid(format!("smtp port {port} tls load failed: {err}")))?,
    );
    return Ok(Some((store, tls_store, disk_watch)));
  }
  if disk_watch.is_some() {
    let err = MailServerError::Config(
      "tls certificate snapshot must be preloaded before listener assembly",
    );
    return Err(Error::Invalid(format!(
      "smtp port {port} tls load failed: {err}"
    )));
  }
  if db_cert_store_enabled {
    let (store, tls_store) = init_cert_store(MailCertStore::empty());
    return Ok(Some((store, tls_store, None)));
  }
  if matches!(role, ServerRole::Submit465 | ServerRole::Submit587) {
    return Err(Error::Invalid(format!(
      "smtp submission port {port} requires configured tls_cert_path and tls_key_path"
    )));
  }
  Ok(None)
}

pub(super) struct TlsWatchReq<'a, B> {
  pub(super) backend: &'a B,
  pub(super) keyring: &'a DkimKeyring,
  pub(super) mail_cfg: &'a MailServerConfig,
  pub(super) role: ServerRole,
  pub(super) port: u16,
  pub(super) stop: &'a Shutdown,
  pub(super) gate: Option<DrainGate>,
}

pub(super) fn resolve_tls_watch<B: KvStore + CdcSource + Clone + 'static>(
  req: TlsWatchReq<'_, B>,
) -> Result<MailTlsWatch<B>> {
  if req.mail_cfg.tls_enabled == Some(false) {
    return Ok((None, None));
  }
  let has_disk_path = trim_opt(req.mail_cfg.tls_cert_path.as_deref()).is_some()
    || trim_opt(req.mail_cfg.tls_key_path.as_deref()).is_some();
  let db_cert_store_enabled =
    req.mail_cfg.tls_cert_snapshot.is_none() && !has_disk_path && probe_db_cert_store(req.backend);
  let Some((mail_store, tls_store, disk_watch)) =
    resolve_mail_tls_cfg(req.mail_cfg, req.role, req.port, db_cert_store_enabled)?
  else {
    return Ok((None, None));
  };
  if db_cert_store_enabled {
    let mut warm = pin!(warm_load_all_tenant_certs(
      req.backend,
      req.keyring,
      &mail_store,
      &tls_store,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    let _ = warm.as_mut().poll(&mut cx);
  }
  Ok((
    Some(tls_store.clone()),
    Some(MailCertWatchOpt {
      backend: req.backend.clone(),
      keyring: req.keyring.clone(),
      mail_store,
      tls_store,
      disk_watch,
      stop: req.stop.child(),
      gate: req.gate,
    }),
  ))
}

pub(super) fn spawn_mail_cert_watch_task<B: KvStore + CdcSource + Clone + 'static>(
  opt: MailCertWatchOpt<B>,
) -> JoinHandle<()> {
  spawn_local(cold_pin(move || async move {
    if opt.stop.hit() || opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
      return;
    }
    let warm_ok = {
      let halt = pin!(wait_stop_or_drain(&opt.stop, opt.gate.as_ref()));
      let warm = pin!(warm_load_all_tenant_certs(
        &opt.backend,
        &opt.keyring,
        &opt.mail_store,
        &opt.tls_store,
      ));
      matches!(select(halt, warm).await, Either::Right(()))
    };
    if warm_ok && let Err(err) = watch_mail_cert_cdc(opt).await {
      warn!("mail cert cdc watch stopped with error: {err}");
    }
  }))
}
