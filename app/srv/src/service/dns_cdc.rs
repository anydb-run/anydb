//! CDC polling and cache invalidation watch loop for dynamic authoritative DNS zones.

use core::{pin::pin, result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_dns_server::{AuthorityService, DynamicZoneSpi};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcCursor, CdcSource, KvStore};
use hio::{Either, select};
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::sleep;
use sd_reload::DrainGate;

use super::dns::wait_stop_or_drain;
use crate::error::Result;

const CDC_POLL_BATCH_LIMIT: usize = 256;
const CDC_ERR_BACKOFF_MIN: Duration = Duration::from_millis(50);
const CDC_ERR_BACKOFF_MAX: Duration = Duration::from_secs(5);
const CDC_IDLE_BACKOFF_MIN: Duration = Duration::from_millis(25);
const CDC_IDLE_BACKOFF_MAX: Duration = Duration::from_secs(5);

fn duration_backoff(min: Duration, max: Duration) -> BackoffState {
  let base_us = u64::try_from(min.as_micros())
    .unwrap_or(u64::MAX)
    .max(1)
    .saturating_mul(2);
  let cap_us = u64::try_from(max.as_micros())
    .unwrap_or(u64::MAX)
    .max(base_us);
  ExpBackoff::new(base_us, cap_us, 63).state()
}

fn next_monotonic_backoff(backoff: &mut BackoffState) -> Duration {
  let cfg = backoff.cfg();
  let shift = backoff.attempt().min(cfg.max_shift());
  let ceil_us = cfg
    .base_us()
    .checked_shl(shift)
    .unwrap_or(cfg.cap_us())
    .min(cfg.cap_us())
    .max(1);
  let floor_us = ceil_us / 2;
  let span_us = (ceil_us / 4).max(1);
  let raw_us = u64::try_from(backoff.next_delay().as_micros()).unwrap_or(ceil_us);
  let jitter_us = raw_us.saturating_sub(1) % span_us;
  Duration::from_micros(floor_us.saturating_add(jitter_us).max(1))
}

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
  let mut err_backoff = duration_backoff(CDC_ERR_BACKOFF_MIN, CDC_ERR_BACKOFF_MAX);
  let mut idle_backoff = duration_backoff(CDC_IDLE_BACKOFF_MIN, CDC_IDLE_BACKOFF_MAX);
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
        next_monotonic_backoff(&mut idle_backoff)
      }
      Err(err) => {
        log::debug!("dns cdc poll failed: {err}");
        idle_backoff.reset();
        next_monotonic_backoff(&mut err_backoff)
      }
    };
    let mut tick = pin!(sleep(delay));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      break;
    }
  }
  Ok(())
}
