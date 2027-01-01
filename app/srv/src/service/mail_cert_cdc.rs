//! Per-core CDC subscription and disk mtime/inode fallback loop for `MailCertStore` (`EM1_04`).

use core::{pin::pin, result::Result as CoreResult, time::Duration};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::DkimKeyring;
use anydb_mail_server::cert::{
  MailCertDiskWatch, MailCertStore, SealedTlsCertRow, TLS_CERT_STORE_TABLE_ID,
  decode_sealed_tls_cert_row, decode_tls_cert_tenant_index_key, decrypt_sealed_tls_row,
  normalize_tls_host, remove_tls_cert_tenant_index_if_empty, tls_cert_tenant_index_prefix,
  validate_pem_bundle_syntax, wildcard_host_for,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KeyRange, KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::{match_row_key, prefix_upper, row_prefix, table_prefix};
use anydb_spi_type::TenantId;
use hio_cert::{CertStore, CertStoreCfg, StaticCert, SystemClock};
use hio_cert_trait::{CertBundle, CertScope};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, select, sleep};
use hlc_clock::HlcTs;
use log::{debug, warn};
use sd_reload::DrainGate;

use super::wait_stop_or_drain;
use crate::error::{Error, Result};

const CERT_CDC_BATCH_LIMIT: usize = 256;
const CERT_SCAN_PAGE_LIMIT: usize = 256;
const CERT_CDC_ERR_MIN: Duration = Duration::from_millis(50);
const CERT_CDC_ERR_MAX: Duration = Duration::from_secs(5);
const CERT_CDC_IDLE_MIN: Duration = Duration::from_millis(25);
// Keep idle polling responsive enough for CDC hot-refresh callers; a 5s ceiling
// outlives short readiness windows once a watcher has gone quiet.
const CERT_CDC_IDLE_MAX: Duration = Duration::from_millis(500);
const CERT_CDC_CURSOR_AUX_TAG: u8 = b'c';
const CERT_CDC_CURSOR_KEY_SUFFIX: &[u8] = b"mail_cert_cdc_cursor";
const CERT_CDC_CURSOR_MAGIC: u32 = 1;

/// Per-core options driving `tls_cert_store` CDC hot-refresh and disk fallback polling.
pub struct MailCertWatchOpt<B: KvStore + CdcSource + Clone + 'static> {
  /// KV store backend providing point reads and `poll_cdc`.
  ///
  /// Must be a logical keyspace view: every key returned by `get`/`scan`/`poll_cdc`
  /// is an R03 logical key with the physical `b'x' || keyspace_id` prefix already
  /// stripped (`ScopedMemKvStore` and `NodeKvBackend` both satisfy this contract).
  /// Callers passing a raw physical store whose keys retain a keyspace prefix would
  /// make [`match_row_key`] observe `b'x'` instead of `b's'` and silently skip rows.
  pub backend: B,
  /// Master keyring used to decrypt `tls_cert_store.key_enc`.
  pub keyring: DkimKeyring,
  /// Per-core `MailCertStore` SNI loader with bounded S3-FIFO + LKG fallback.
  pub mail_store: MailCertStore,
  /// Per-core `CertStore` wrapped around `mail_store` for SMTP TLS listeners.
  pub tls_store: CertStore<MailCertStore, SystemClock>,
  /// Optional disk mtime/inode polling watcher when file-backed fallback is configured.
  pub disk_watch: Option<MailCertDiskWatch>,
  /// Shutdown latch of this worker core.
  pub stop: Shutdown,
  /// Optional graceful reload drain gate.
  pub gate: Option<DrainGate>,
}

/// Installs an async-safe rustls/graviola certificate validator onto `mail_store` before watching.
pub fn install_rustls_pair_check(mail_store: &MailCertStore) {
  mail_store.set_validator(Rc::new(|cert_pem, key_pem| {
    // Structural PEM/DER check runs synchronously inside `MailCertStore::validate_pair`;
    // full `rustls` handshake verification runs on `CertStore::resolve_tcp` before caching.
    validate_pem_bundle_syntax(cert_pem, key_pem)
  }));
}

async fn scan_cert_index<B: KvStore>(backend: &B) -> CoreResult<Vec<u64>, KvErr> {
  let prefix = tls_cert_tenant_index_prefix().map_err(|_| KvErr::InvalidRange)?;
  let end = prefix_upper(&prefix).map_err(|_| KvErr::InvalidRange)?;
  let mut tenants = Vec::new();
  let mut start = prefix;
  loop {
    let pair_li = backend
      .scan(
        &KeyRange::forward(start.clone(), end.clone(), CERT_SCAN_PAGE_LIMIT),
        None,
        None,
      )
      .await?;
    let page_len = pair_li.len();
    let mut last_key = None;
    for pair in pair_li {
      last_key = Some(pair.key.clone());
      if let Some(tenant_id) = decode_tls_cert_tenant_index_key(&pair.key)
        && tenant_id != 0
      {
        tenants.push(tenant_id);
      }
    }
    if page_len < CERT_SCAN_PAGE_LIMIT {
      break;
    }
    let Some(mut next_start) = last_key else {
      break;
    };
    next_start.push(0);
    if next_start <= start || (!end.is_empty() && next_start >= end) {
      break;
    }
    start = next_start;
  }
  tenants.sort_unstable();
  tenants.dedup();
  Ok(tenants)
}

/// Returns `Some(has_cert)` when the certificate tenant index is authoritative.
pub async fn probe_cert_index<B: KvStore>(backend: &B) -> Option<bool> {
  let tenants = scan_cert_index(backend).await.ok()?;
  Some(!tenants.is_empty())
}

/// Performs an initial bootstrap warm-load across indexed tenants into `mail_store`.
pub async fn warm_load_all_tenant_certs<B: KvStore>(
  backend: &B,
  keyring: &DkimKeyring,
  mail_store: &MailCertStore,
  tls_store: &CertStore<MailCertStore, SystemClock>,
) {
  match scan_cert_index(backend).await {
    Ok(tenant_li) => {
      warm_load_tenant_certs_inner(backend, keyring, mail_store, tls_store, &tenant_li).await;
    }
    Err(err) => {
      warn!("failed scanning tls_cert tenant index during warm-load: {err}");
    }
  }
}

async fn warm_load_tenant_certs_inner<B: KvStore>(
  backend: &B,
  keyring: &DkimKeyring,
  mail_store: &MailCertStore,
  tls_store: &CertStore<MailCertStore, SystemClock>,
  tenant_id_li: &[u64],
) {
  let now_ms = current_unix_ms();
  for &tenant_id in tenant_id_li {
    // Logical keyspace view: `row_prefix` matches the keys returned by `scan`.
    let Ok(prefix) = row_prefix(true, &tenant_id.to_be_bytes(), TLS_CERT_STORE_TABLE_ID) else {
      continue;
    };
    let Ok(end) = prefix_upper(&prefix) else {
      continue;
    };
    let mut start = prefix;
    loop {
      let pair_li = match backend
        .scan(
          &KeyRange::forward(start.clone(), end.clone(), CERT_SCAN_PAGE_LIMIT),
          None,
          None,
        )
        .await
      {
        Ok(li) => li,
        Err(err) => {
          warn!("failed initial tls_cert_store scan for tenant={tenant_id}: {err}");
          break;
        }
      };
      let page_len = pair_li.len();
      let mut last_key = None;
      for pair in pair_li {
        last_key = Some(pair.key.clone());
        let row = match decode_sealed_tls_cert_row(&pair.key, &pair.val) {
          Ok(row) => row,
          Err(err) => {
            warn!("failed decoding tls_cert_store row for tenant={tenant_id}: {err}");
            continue;
          }
        };
        let host = row.host_norm.clone();
        if verify_and_apply_row(keyring, mail_store, tls_store, &row, now_ms).await {
          debug!("warm-loaded tls_cert_store host={host} tenant={tenant_id}");
        }
      }
      if page_len < CERT_SCAN_PAGE_LIMIT {
        break;
      }
      let Some(mut next_start) = last_key else {
        break;
      };
      next_start.push(0);
      if next_start <= start || (!end.is_empty() && next_start >= end) {
        break;
      }
      start = next_start;
    }
  }
}

async fn verify_and_apply_row(
  keyring: &DkimKeyring,
  mail_store: &MailCertStore,
  tls_store: &CertStore<MailCertStore, SystemClock>,
  row: &SealedTlsCertRow,
  now_ms: u64,
) -> bool {
  // Pre-verify decrypted bundle via `CertStore` before mutating or invalidating cached SNI state.
  let Some(host_norm) = normalize_tls_host(&row.host_norm) else {
    return false;
  };
  let Ok(key_pem) = decrypt_sealed_tls_row(keyring, row) else {
    warn!("failed to decrypt tls_cert_store key for host={host_norm}; keeping LKG");
    return false;
  };
  if !verify_pem_pair_rustls(&row.cert_pem, &key_pem).await {
    warn!("rustls rejected tls_cert_store candidate for host={host_norm}; keeping LKG");
    return false;
  }
  let changed = match mail_store.apply_sealed_row(keyring, row, now_ms) {
    Ok(changed) => changed,
    Err(err) => {
      warn!("rejected tls_cert_store update for host={host_norm} (LKG preserved): {err}");
      return false;
    }
  };
  if changed {
    invalidate_cert_store_host(tls_store, &host_norm);
  }
  changed
}

/// Verifies a candidate PEM pair against rustls before calling `replace_default_validated`.
async fn verify_pem_pair_rustls(cert_pem: &str, key_pem: &str) -> bool {
  let probe = CertStore::new(
    StaticCert::new(
      CertBundle::pem(cert_pem.to_owned(), key_pem.to_owned()).with_scope(CertScope::Default),
    ),
    SystemClock,
    CertStoreCfg::new(),
  );
  probe.resolve_tcp(None).await.is_some()
}

fn invalidate_cert_store_host(tls_store: &CertStore<MailCertStore, SystemClock>, host_norm: &str) {
  if let Some(parent) = host_norm.strip_prefix("*.") {
    // Invalidate a representative single-label child so `CertStore` drops `Place::Wild(parent)`.
    let probe = format!("a.{parent}");
    tls_store.invalidate(&probe);
  } else {
    tls_store.invalidate(host_norm);
    if let Some(wild) = wildcard_host_for(host_norm)
      && let Some(parent) = wild.strip_prefix("*.")
    {
      let probe = format!("a.{parent}");
      tls_store.invalidate(&probe);
    }
  }
}

#[derive(Default)]
struct SyncCertCdcOutcome {
  event_cnt: usize,
  cert_event_cnt: usize,
  refreshed_cnt: usize,
}

enum CursorSyncErr {
  Corrupt(String),
  Transient(String),
}

impl CursorSyncErr {
  fn as_str(&self) -> &str {
    match self {
      Self::Corrupt(msg) | Self::Transient(msg) => msg,
    }
  }
}

fn cert_cdc_cursor_key() -> CoreResult<Vec<u8>, String> {
  let mut key = table_prefix(
    true,
    &TenantId::ROOT.get().to_be_bytes(),
    TLS_CERT_STORE_TABLE_ID,
  )
  .map_err(|err| format!("failed encoding mail cert cdc cursor key: {err}"))?;
  key.push(CERT_CDC_CURSOR_AUX_TAG);
  key.extend_from_slice(CERT_CDC_CURSOR_KEY_SUFFIX);
  Ok(key)
}

fn encode_cdc_cursor(cursor: CdcCursor) -> [u8; 20] {
  let mut out = [0_u8; 20];
  out[0..4].copy_from_slice(&CERT_CDC_CURSOR_MAGIC.to_be_bytes());
  out[4..12].copy_from_slice(&cursor.commit_ts.physical_ms.to_be_bytes());
  out[12..16].copy_from_slice(&cursor.commit_ts.logical.to_be_bytes());
  out[16..20].copy_from_slice(&cursor.seq.to_be_bytes());
  out
}

fn decode_cdc_cursor(raw: &[u8]) -> CoreResult<CdcCursor, String> {
  let [
    a0,
    a1,
    a2,
    a3,
    p0,
    p1,
    p2,
    p3,
    p4,
    p5,
    p6,
    p7,
    l0,
    l1,
    l2,
    l3,
    s0,
    s1,
    s2,
    s3,
  ] = *raw
  else {
    return Err(format!(
      "corrupt mail cert cdc cursor: expected 20 bytes, got {}",
      raw.len()
    ));
  };
  let magic = u32::from_be_bytes([a0, a1, a2, a3]);
  if magic != CERT_CDC_CURSOR_MAGIC {
    return Err(format!(
      "corrupt mail cert cdc cursor: unexpected magic {magic}"
    ));
  }
  let physical_ms = u64::from_be_bytes([p0, p1, p2, p3, p4, p5, p6, p7]);
  let logical = u32::from_be_bytes([l0, l1, l2, l3]);
  let seq = u32::from_be_bytes([s0, s1, s2, s3]);
  Ok(CdcCursor::new(HlcTs::new(physical_ms, logical), seq))
}

async fn load_cert_cdc_cursor<B: KvStore>(backend: &B) -> Result<CdcCursor> {
  let key = cert_cdc_cursor_key().map_err(Error::Server)?;
  match backend.get(&key, None, None).await {
    Ok(Some(raw)) => decode_cdc_cursor(&raw).map_err(|msg| {
      warn!("corrupt mail cert cdc cursor watermark; halting watcher: {msg}");
      Error::Server(msg)
    }),
    Ok(None) => Ok(CdcCursor::ZERO),
    Err(err) => {
      warn!("failed loading mail cert cdc cursor watermark: {err}");
      Err(Error::Kv(err))
    }
  }
}

async fn save_cert_cdc_cursor<B: KvStore>(
  backend: &B,
  cursor: CdcCursor,
) -> CoreResult<(), CursorSyncErr> {
  if cursor == CdcCursor::ZERO {
    return Ok(());
  }
  let key = cert_cdc_cursor_key().map_err(CursorSyncErr::Transient)?;
  let fence = backend
    .shard_fence(&key)
    .map_err(|err| CursorSyncErr::Transient(format!("mail cert cdc cursor fence failed: {err}")))?;
  let mut txn = backend
    .begin(None)
    .await
    .map_err(|err| CursorSyncErr::Transient(format!("mail cert cdc cursor begin failed: {err}")))?;
  let existing = match txn.get(&key, None).await {
    Ok(Some(raw)) => match decode_cdc_cursor(&raw) {
      Ok(prev) => Some(prev),
      Err(msg) => {
        let _ = txn.rollback().await;
        return Err(CursorSyncErr::Corrupt(msg));
      }
    },
    Ok(None) => None,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(CursorSyncErr::Transient(format!(
        "mail cert cdc cursor read failed: {err}"
      )));
    }
  };
  if existing.is_some_and(|prev| prev >= cursor) {
    let _ = txn.rollback().await;
    return Ok(());
  }
  let cond = if existing.is_some() {
    WriteCond::None
  } else {
    WriteCond::IfAbsent
  };
  if let Err(err) = txn.put_cond(key, encode_cdc_cursor(cursor).to_vec(), cond) {
    let _ = txn.rollback().await;
    return Err(CursorSyncErr::Transient(format!(
      "mail cert cdc cursor put failed: {err}"
    )));
  }
  txn.commit(&[fence], None).await.map_err(|err| {
    CursorSyncErr::Transient(format!("mail cert cdc cursor commit failed: {err}"))
  })?;
  Ok(())
}

/// Matches a colocated `tls_cert_store` primary row key with a non-empty shard and handle.
fn cert_row_match(key: &[u8]) -> Option<(&[u8], &[u8])> {
  // Keep the pre-refactor contract: certificate rows are colocated and never carry an
  // empty handle, so non-colocated or bare-prefix keys must not count as cert rows.
  // Keys arrive from a logical keyspace view (see `MailCertWatchOpt::backend`), so the
  // physical `b'x' || keyspace_id` prefix is already stripped before matching.
  match_row_key(key, TLS_CERT_STORE_TABLE_ID)
    .filter(|(shard, handle)| !shard.is_empty() && !handle.is_empty())
}

async fn sync_cert_cdc_once<B: KvStore + CdcSource + Clone + 'static>(
  opt: &MailCertWatchOpt<B>,
  cursor: &mut CdcCursor,
  cursor_dirty: &mut bool,
) -> CoreResult<SyncCertCdcOutcome, CursorSyncErr> {
  let mut outcome = SyncCertCdcOutcome::default();
  loop {
    // `poll_cdc` comes from a logical keyspace view, so events carry unprefixed R03 keys.
    let page = match opt
      .backend
      .poll_cdc(*cursor, CERT_CDC_BATCH_LIMIT, None)
      .await
    {
      Ok(page) => page,
      Err(KvErr::CdcCursorExpired { earliest }) => {
        warn!(
          "mail cert cdc cursor outside retained window (earliest {earliest:?}); recovering from warm KV scan"
        );
        warm_load_all_tenant_certs(&opt.backend, &opt.keyring, &opt.mail_store, &opt.tls_store)
          .await;
        *cursor = *earliest;
        *cursor_dirty = true;
        save_cert_cdc_cursor(&opt.backend, *cursor).await?;
        *cursor_dirty = false;
        return Ok(outcome);
      }
      Err(err) => return Err(CursorSyncErr::Transient(err.to_string())),
    };
    outcome.event_cnt = outcome.event_cnt.saturating_add(page.event_li.len());
    let now_ms = current_unix_ms();
    for event in &page.event_li {
      let cert_row = cert_row_match(&event.key);
      if cert_row.is_some() {
        outcome.cert_event_cnt = outcome.cert_event_cnt.saturating_add(1);
      }
      if event.op == CdcOp::Put && cert_row.is_some() {
        let Some(raw) = event.val.as_deref() else {
          warn!("tls_cert_store CDC put missing value (LKG preserved)");
          continue;
        };
        let row = match decode_sealed_tls_cert_row(&event.key, raw) {
          Ok(row) => row,
          Err(err) => {
            warn!("tls_cert_store CDC row decode failed (LKG preserved): {err}");
            continue;
          }
        };
        if verify_and_apply_row(&opt.keyring, &opt.mail_store, &opt.tls_store, &row, now_ms).await {
          outcome.refreshed_cnt = outcome.refreshed_cnt.saturating_add(1);
        }
        continue;
      }
      match opt.mail_store.apply_cdc_event(&opt.keyring, event, now_ms) {
        Ok(Some(host_norm)) => {
          invalidate_cert_store_host(&opt.tls_store, &host_norm);
          outcome.refreshed_cnt = outcome.refreshed_cnt.saturating_add(1);
          if event.op == CdcOp::Delete
            && let Some((shard, _)) = cert_row
            && let Ok(raw) = <[u8; 8]>::try_from(shard)
          {
            let tenant_id = u64::from_be_bytes(raw);
            remove_tls_cert_tenant_index_if_empty(&opt.backend, tenant_id)
              .await
              .map_err(|err| {
                CursorSyncErr::Transient(format!(
                  "failed removing tls_cert tenant index for tenant={tenant_id}: {err}"
                ))
              })?;
          }
        }
        Ok(None) => {}
        Err(err) => {
          warn!("tls_cert_store CDC update rejected (LKG preserved): {err}");
        }
      }
    }
    if page.next_cursor > *cursor {
      *cursor = page.next_cursor;
    }
    if !page.has_more || page.event_li.is_empty() {
      if outcome.cert_event_cnt > 0 {
        *cursor_dirty = true;
      }
      if *cursor_dirty {
        save_cert_cdc_cursor(&opt.backend, *cursor).await?;
        *cursor_dirty = false;
      }
      return Ok(outcome);
    }
  }
}

/// Runs the per-core `tls_cert_store` CDC watcher and disk mtime/inode fallback poller.
pub async fn watch_mail_cert_cdc<B: KvStore + CdcSource + Clone + 'static>(
  mut opt: MailCertWatchOpt<B>,
) -> Result<()> {
  warm_load_all_tenant_certs(&opt.backend, &opt.keyring, &opt.mail_store, &opt.tls_store).await;
  let mut cursor = load_cert_cdc_cursor(&opt.backend).await?;
  let mut cursor_dirty = false;
  let mut err_backoff = ExpBackoff::from_duration(CERT_CDC_ERR_MIN, CERT_CDC_ERR_MAX).state();
  let mut idle_backoff = ExpBackoff::from_duration(CERT_CDC_IDLE_MIN, CERT_CDC_IDLE_MAX).state();
  let mut halt_wait = pin!(wait_stop_or_drain(&opt.stop, opt.gate.as_ref()));
  loop {
    if opt.stop.hit() || opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
      break;
    }
    let delay = match sync_cert_cdc_once(&opt, &mut cursor, &mut cursor_dirty).await {
      Ok(outcome) => {
        err_backoff.reset();
        if outcome.refreshed_cnt > 0 {
          debug!(
            "mail cert cdc refreshed {} SNI entries across {} events",
            outcome.refreshed_cnt, outcome.event_cnt
          );
        }
        if outcome.event_cnt > 0 {
          idle_backoff.reset();
        }
        idle_backoff.next_equal_jitter()
      }
      Err(CursorSyncErr::Corrupt(msg)) => {
        warn!("halting mail cert cdc watcher on corrupt persisted cursor: {msg}");
        return Err(Error::Server(msg));
      }
      Err(err @ CursorSyncErr::Transient(_)) => {
        warn!("mail cert cdc sync failed (retrying): {}", err.as_str());
        idle_backoff.reset();
        err_backoff.next_equal_jitter()
      }
    };

    if let Some(watch) = opt.disk_watch.as_mut() {
      match watch
        .poll_if_changed(&opt.mail_store, current_unix_ms())
        .await
      {
        Ok(true) => {
          // Any valid DNS host invalidation clears `CertStore.default` so the reloaded snapshot takes effect.
          opt.tls_store.invalidate("default.invalid");
        }
        Ok(false) => {}
        Err(err) => warn!("mail disk tls fallback reload failed (LKG preserved): {err}"),
      }
    }

    let mut tick = pin!(sleep(delay));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      break;
    }
  }
  Ok(())
}

fn current_unix_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|d| u64::try_from(d.as_millis()).ok())
    .unwrap_or(0)
}
