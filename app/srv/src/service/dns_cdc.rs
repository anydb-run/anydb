//! CDC polling and cache invalidation watch loop for dynamic authoritative DNS zones.

use core::{pin::pin, result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_dns_server::{AuthorityService, DynamicZoneSpi};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcCursor, CdcSource, KvStore};
use hio::{Either, select};
use hio_ctrl::ExpBackoff;
use hio_exec::sleep;
use sd_reload::DrainGate;

use super::dns::wait_stop_or_drain;
use crate::error::Result;

const CDC_POLL_BATCH_LIMIT: usize = 256;
const CDC_ERR_BACKOFF_MIN: Duration = Duration::from_millis(50);
const CDC_ERR_BACKOFF_MAX: Duration = Duration::from_secs(5);
const CDC_IDLE_BACKOFF_MIN: Duration = Duration::from_millis(25);
const CDC_IDLE_BACKOFF_MAX: Duration = Duration::from_secs(5);

#[derive(Default)]
struct SyncCdcOutcome {
  event_cnt: usize,
  invalidated_cnt: usize,
}

async fn sync_cdc_once<B: KvStore + CdcSource + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: &AuthorityService<B, D>,
  cursor: &mut CdcCursor,
) -> CoreResult<SyncCdcOutcome, String> {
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
      Err(err) => return Err(err.to_string()),
    }
  }
}

pub(super) async fn watch_cdc<
  B: KvStore + CdcSource + Clone + 'static,
  D: DynamicZoneSpi + 'static,
>(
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
      Err(err) => {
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
