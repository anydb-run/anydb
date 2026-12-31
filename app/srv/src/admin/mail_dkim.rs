//! DKIM ensure worker channel contract and SQL bridge (`EM1_12`).

#[cfg(all(feature = "mail_send", feature = "role-sql"))]
use core::time::Duration;
use core::{fmt, result::Result as CoreResult};
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
use core::{future::Future, pin::Pin};
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
use std::rc::Rc;

#[cfg(feature = "mail_send")]
use anydb_mail_core::{Error as MailCoreErr, MailPlane, normalize_domain};
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
use anydb_pg_engine::{MailDkimEnsureBridge, MailResult, MailSqlErr};
#[cfg(feature = "mail_send")]
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
#[cfg(feature = "mail_send")]
use anydb_spi_type::TenantId;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
use hio_exec::timeout;
#[cfg(feature = "mail_send")]
use hio_http_base::vocab::StatusCode;
use serde::{Deserialize, Serialize};

#[cfg(all(feature = "mail_send", feature = "role-sql"))]
use super::http::admin_unix_ms;

#[cfg(all(feature = "mail_send", feature = "role-sql"))]
const ENSURE_FORWARD_TIMEOUT: Duration = Duration::from_secs(15);

/// Public DNS TXT entry returned for one provisioned DKIM slot (zero secret material).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MailDkimSlotResp {
  /// Slot index (`0` = `s1`, `1` = `s2`).
  pub slot: u8,
  /// Selector name (`"s1"` or `"s2"`).
  pub selector: String,
  /// Key rotation state (`DKIM_ACTIVE`, `DKIM_WARMUP`, `DKIM_RETIRING`).
  pub state: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Fully qualified DNS TXT record host (`"{selector}._domainkey.{domain}"`).
  pub host: String,
  /// Formatted DKIM public key TXT value (`"v=DKIM1; ..."`).
  pub txt: String,
}

/// Strict JSON success response returned by a DKIM ensure request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MailDkimEnsureResp {
  /// Always `true` on success.
  pub ok: bool,
  /// Canonical normalized domain name.
  pub domain: String,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Resolved mail domain identifier.
  pub domain_id: u64,
  /// Whether a fresh `s1` key was created and activated (`false` when already provisioned).
  pub created: bool,
  /// Public DNS TXT records for eligible DKIM slots in deterministic slot order.
  pub slots: Vec<MailDkimSlotResp>,
}

/// Safe diagnostic error returned by cross-core `dkim_ensure_public_slots` calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailDkimEnsureErr {
  /// HTTP status code returned to the caller (`400`, `404`, `500`, or `503`).
  pub status: u16,
  /// Secret-free diagnostic message.
  pub message: String,
}

/// Cross-core request routed to core 0's mail plane.
pub struct MailDkimEnsureCmd {
  /// Canonical normalized domain name.
  pub domain: String,
  /// Optional explicit owning tenant identifier.
  pub tenant_id: Option<u64>,
  /// Whether `DKIM_WARMUP` slots should be included in the response.
  pub include_warmup: bool,
  /// Request receipt timestamp in Unix milliseconds.
  pub now_ms: u64,
  /// One-shot reply channel answered by core 0.
  pub reply: MAsyncTx<mpmc::Ring<CoreResult<MailDkimEnsureResp, MailDkimEnsureErr>>>,
}

impl fmt::Debug for MailDkimEnsureCmd {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("MailDkimEnsureCmd")
      .field("domain", &self.domain)
      .field("tenant_id", &self.tenant_id)
      .field("include_warmup", &self.include_warmup)
      .field("now_ms", &self.now_ms)
      .finish_non_exhaustive()
  }
}

/// Sender handle for cross-core DKIM ensure requests.
pub type MailDkimEnsureTx = MAsyncTx<mpmc::Ring<MailDkimEnsureCmd>>;
/// Receiver handle serviced by core 0 holding `MailPlane` + `DkimKeyring`.
pub type MailDkimEnsureRx = MAsyncRx<mpmc::Ring<MailDkimEnsureCmd>>;

/// Builds the bounded cross-core channel for DKIM ensure requests.
#[must_use]
pub fn mail_dkim_ensure_channel() -> (MailDkimEnsureTx, MailDkimEnsureRx) {
  mpmc::bounded_async(16)
}

/// SQL bridge forwarding `mail.ensure_dkim` to the core 0 mail plane.
///
/// The bridge holds a `Send` `MailDkimEnsureTx` handle; callers expose it to
/// SQL execution as `!Send` through `Rc<dyn MailDkimEnsureBridge>`.
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
pub struct MailDkimEnsureTxBridge {
  tx: MailDkimEnsureTx,
}

#[cfg(all(feature = "mail_send", feature = "role-sql"))]
impl MailDkimEnsureTxBridge {
  /// Wraps the admin ensure channel sender into a bridge handle.
  #[must_use]
  pub fn new(tx: MailDkimEnsureTx) -> Self {
    Self { tx }
  }
}

#[cfg(all(feature = "mail_send", feature = "role-sql"))]
impl MailDkimEnsureBridge for MailDkimEnsureTxBridge {
  fn ensure_dkim<'a>(
    &'a self,
    tenant_id: TenantId,
    domain: &'a str,
    include_warmup: bool,
    caller_is_admin: bool,
  ) -> Pin<Box<dyn Future<Output = MailResult<String>> + 'a>> {
    Box::pin(async move {
      // Caller authorization is enforced by the SQL mail operation before dispatch.
      let _ = caller_is_admin;
      let now_ms = match admin_unix_ms() {
        Ok(ms) => ms,
        Err(err) => return Err(MailSqlErr::new("0A000", err.message())),
      };
      let (reply_tx, reply_rx) = mpmc::bounded_async(1);
      let cmd = MailDkimEnsureCmd {
        domain: domain.to_owned(),
        tenant_id: Some(tenant_id.get()),
        include_warmup,
        now_ms,
        reply: reply_tx,
      };
      if self.tx.send(cmd).await.is_err() {
        return Err(MailSqlErr::new(
          "0A000",
          "mail dkim ensure service unavailable",
        ));
      }
      let outcome = match timeout(ENSURE_FORWARD_TIMEOUT, reply_rx.recv()).await {
        Ok(Ok(res)) => res,
        _ => return Err(MailSqlErr::new("57014", "mail dkim ensure timeout")),
      };
      match outcome {
        Ok(resp) => sonic_rs::to_string(&resp)
          .map_err(|_| MailSqlErr::new("XX000", "mail dkim ensure response serialization failed")),
        Err(err) => Err(map_bridge_err(err)),
      }
    })
  }
}

/// Wraps an ensure channel sender into the engine-facing SQL bridge.
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
#[must_use]
pub fn mail_dkim_ensure_bridge(tx: MailDkimEnsureTx) -> Rc<dyn MailDkimEnsureBridge> {
  Rc::new(MailDkimEnsureTxBridge::new(tx))
}

#[cfg(all(feature = "mail_send", feature = "role-sql"))]
fn map_bridge_err(err: MailDkimEnsureErr) -> MailSqlErr {
  let sqlstate = match err.status {
    400 | 404 => "22023",
    503 => "0A000",
    504 => "57014",
    _ => "XX000",
  };
  MailSqlErr::new(sqlstate, err.message)
}

/// Executes one validated [`MailDkimEnsureCmd`] against `plane` and returns public DNS TXT slots.
#[cfg(feature = "mail_send")]
pub async fn execute_mail_dkim_ensure<B: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<B, O>,
  cmd: &MailDkimEnsureCmd,
) -> CoreResult<MailDkimEnsureResp, MailDkimEnsureErr> {
  let domain_norm = normalize_domain(&cmd.domain).map_err(map_mail_core_err)?;
  let (tenant_id, domain_id, clean_domain) = match cmd.tenant_id {
    Some(raw_tid) => {
      let tid = TenantId::new(raw_tid).ok_or_else(|| MailDkimEnsureErr {
        status: StatusCode::BAD_REQUEST.as_u16(),
        message: String::from("tenant_id must be non-zero"),
      })?;
      let dom = plane
        .domain_by_name(tid, &domain_norm)
        .await
        .map_err(map_mail_core_err)?
        .ok_or_else(|| MailDkimEnsureErr {
          status: StatusCode::NOT_FOUND.as_u16(),
          message: format!("mail domain `{domain_norm}` not found for tenant {raw_tid}"),
        })?;
      (tid, dom.domain_id, dom.domain_norm)
    }
    None => {
      let (tid, domain_id) = plane
        .find_domain_global(&domain_norm)
        .await
        .map_err(map_mail_core_err)?
        .ok_or_else(|| MailDkimEnsureErr {
          status: StatusCode::NOT_FOUND.as_u16(),
          message: format!("mail domain `{domain_norm}` not found"),
        })?;
      (tid, domain_id, domain_norm)
    }
  };

  let ensured = plane
    .dkim_ensure_public_slots(
      tenant_id,
      domain_id,
      &clean_domain,
      cmd.include_warmup,
      cmd.now_ms,
    )
    .await
    .map_err(map_mail_core_err)?;
  let slots = ensured
    .slots
    .into_iter()
    .map(|slot| MailDkimSlotResp {
      slot: slot.slot,
      selector: slot.selector,
      state: slot.state,
      generation: slot.generation,
      host: slot.host,
      txt: slot.txt,
    })
    .collect();
  Ok(MailDkimEnsureResp {
    ok: true,
    domain: clean_domain,
    tenant_id: tenant_id.get(),
    domain_id,
    created: ensured.created,
    slots,
  })
}

/// Serves queued [`MailDkimEnsureCmd`] commands on core 0 holding `plane` (`MailPlane` + `DkimKeyring`).
#[cfg(feature = "mail_send")]
pub async fn serve_mail_dkim_ensures<B: KvStore + Clone, O: ObjStore>(
  rx: MailDkimEnsureRx,
  plane: MailPlane<B, O>,
) {
  while let Ok(cmd) = rx.recv().await {
    let res = execute_mail_dkim_ensure(&plane, &cmd).await;
    let _ = cmd.reply.send(res).await;
  }
}

#[cfg(feature = "mail_send")]
fn map_mail_core_err(err: MailCoreErr) -> MailDkimEnsureErr {
  let (status, message) = match err {
    MailCoreErr::InvalidArgument(reason) => (StatusCode::BAD_REQUEST.as_u16(), reason.to_owned()),
    MailCoreErr::NotFound => (
      StatusCode::NOT_FOUND.as_u16(),
      String::from("mail domain not found"),
    ),
    MailCoreErr::Crypto => (
      StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
      String::from("dkim keyring or cryptographic operation failed"),
    ),
    other => (
      StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
      other.to_string(),
    ),
  };
  MailDkimEnsureErr { status, message }
}
