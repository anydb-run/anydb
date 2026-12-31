//! CDC polling and cache invalidation watch loop for dynamic authoritative DNS zones.

use core::{pin::pin, result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_dns_server::{AuthorityService, DynamicZoneSpi};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcCursor, CdcSource, KvErr, KvStore};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, select, sleep};
use sd_reload::DrainGate;

use super::dns::wait_stop_or_drain;
use crate::error::Result;

const CDC_POLL_BATCH_LIMIT: usize = 256;
const CDC_ERR_BACKOFF_MIN: Duration = Duration::from_millis(50);
const CDC_ERR_BACKOFF_MAX: Duration = Duration::from_secs(5);
const CDC_IDLE_BACKOFF_MIN: Duration = Duration::from_millis(25);
const CDC_IDLE_BACKOFF_MAX: Duration = Duration::from_secs(5);

#[derive(Default)]
pub struct SyncCdcOutcome {
  /// Number of CDC events consumed in this sync round.
  pub event_cnt: usize,
  /// Number of cache invalidations triggered by consumed events.
  pub invalidated_cnt: usize,
  /// Number of cache resets caused by an expired cursor.
  pub cache_reset_cnt: usize,
}

#[derive(Debug)]
pub enum SyncCdcError {
  /// The cursor is still outside the retained window at the same position.
  CursorStalled(CdcCursor),
  /// Any non-cursor storage failure reported by `poll_cdc`.
  Poll(KvErr),
}

/// Polls one retained CDC window and applies cache invalidations.
pub async fn sync_cdc_once<
  B: KvStore + CdcSource + Clone + 'static,
  D: DynamicZoneSpi + 'static,
>(
  authority: &AuthorityService<B, D>,
  cursor: &mut CdcCursor,
) -> CoreResult<SyncCdcOutcome, SyncCdcError> {
  let store = authority.dns_plane().store();
  let mut outcome = SyncCdcOutcome::default();
  loop {
    match store.poll_cdc(*cursor, CDC_POLL_BATCH_LIMIT, None).await {
      Ok(page) => {
        outcome.event_cnt = outcome.event_cnt.saturating_add(page.event_li.len());
        for event in &page.event_li {
          if authority.apply_cdc_event(event) {
            outcome.invalidated_cnt = outcome.invalidated_cnt.saturating_add(1);
          }
        }
        if page.next_cursor > *cursor {
          *cursor = page.next_cursor;
        }
        if !page.has_more || page.event_li.is_empty() {
          return Ok(outcome);
        }
      }
      Err(KvErr::CdcCursorExpired { earliest }) => {
        let earliest = *earliest;
        if earliest <= *cursor {
          return Err(SyncCdcError::CursorStalled(earliest));
        }
        // Reset the cache before any query can observe the new cursor generation.
        authority.clear_cache();
        *cursor = earliest;
        outcome.cache_reset_cnt = outcome.cache_reset_cnt.saturating_add(1);
      }
      Err(err) => return Err(SyncCdcError::Poll(err)),
    }
  }
}

/// Runs the DNS CDC watch loop until shutdown or drain completes.
pub async fn watch_cdc<B: KvStore + CdcSource + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: Rc<AuthorityService<B, D>>,
  stop: Shutdown,
  gate: Option<DrainGate>,
) -> Result<()> {
  let mut cursor = CdcCursor::ZERO;
  let mut err_backoff = ExpBackoff::from_duration(CDC_ERR_BACKOFF_MIN, CDC_ERR_BACKOFF_MAX).state();
  let mut idle_backoff =
    ExpBackoff::from_duration(CDC_IDLE_BACKOFF_MIN, CDC_IDLE_BACKOFF_MAX).state();
  let mut halt_wait = pin!(wait_stop_or_drain(&stop, gate.as_ref()));
  loop {
    if stop.hit() || gate.as_ref().is_some_and(DrainGate::is_draining) {
      break;
    }
    let delay = match sync_cdc_once(&authority, &mut cursor).await {
      Ok(outcome) => {
        err_backoff.reset();
        if outcome.cache_reset_cnt > 0 {
          log::debug!("dns cdc cursor expired; reset cache and resumed from retained window");
        }
        if outcome.invalidated_cnt > 0 {
          log::debug!(
            "dns cdc invalidated {} cache entries across {} events",
            outcome.invalidated_cnt,
            outcome.event_cnt
          );
        }
        if outcome.event_cnt > 0 {
          idle_backoff.reset();
        }
        idle_backoff.next_equal_jitter()
      }
      Err(SyncCdcError::CursorStalled(earliest)) => {
        log::debug!("dns cdc cursor stalled at expired position {earliest:?}");
        idle_backoff.reset();
        err_backoff.next_equal_jitter()
      }
      Err(SyncCdcError::Poll(err)) => {
        log::debug!("dns cdc poll failed: {err}");
        idle_backoff.reset();
        err_backoff.next_equal_jitter()
      }
    };
    let mut tick = pin!(sleep(delay));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      break;
    }
  }
  Ok(())
}
