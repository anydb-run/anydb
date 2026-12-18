//! Frame projection: rows are retained, watermarks wait for the last chunk.

use anydb_kv_proto::cdcpb;

use super::{EVENT_REGION_MAX, EVENT_ROW_BATCH_MAX, GrpcCdcSource, PendingFrame, StoreMsg};
use crate::{cdc::CdcPollReq, error::KvResult};

impl GrpcCdcSource {
  /// Decodes one buffered frame into the retained output buffers.
  ///
  /// Rows are stored on `self` as they are decoded, while every watermark of
  /// the frame is held on the remaining chunk so a failure, a cancellation or a
  /// split can never advance the checkpoint past events that were not
  /// delivered yet.
  pub(super) async fn ingest_event(&self, frame: PendingFrame, req: &CdcPollReq) -> KvResult<()> {
    let PendingFrame {
      mut event_li,
      resolved_ts,
      mut region_resolved_li,
    } = frame;
    // A burst larger than the region bound is flow controlled, not rejected:
    // the tail returns to the queue and the stream stays open.
    let mut rest_event_li = if event_li.len() > EVENT_REGION_MAX {
      event_li.split_off(EVENT_REGION_MAX)
    } else {
      Vec::new()
    };
    let mut row_budget = EVENT_ROW_BATCH_MAX.saturating_sub(self.event_row_buf_li.borrow().len());
    let mut row_full = false;
    for mut region_event in event_li {
      if row_full {
        rest_event_li.push(region_event);
        continue;
      }
      // Query the live registry for every event: a split recovered from an
      // earlier event in this frame must admit its children immediately.
      let region_active = self
        .region_map
        .borrow()
        .contains_key(&region_event.region_id);
      match region_event.body.take() {
        Some(cdcpb::event::Body::Entries(entry_payload)) => {
          if region_active && !entry_payload.entry_li.is_empty() {
            let mut entry_li = entry_payload.entry_li;
            if entry_li.len() > row_budget {
              let rest_li = entry_li.split_off(row_budget);
              self.event_row_buf_li.borrow_mut().extend(entry_li);
              row_budget = 0;
              row_full = true;
              region_event.body = Some(cdcpb::event::Body::Entries(cdcpb::EventEntries {
                entry_li: rest_li,
              }));
              rest_event_li.push(region_event);
            } else {
              row_budget -= entry_li.len();
              self.event_row_buf_li.borrow_mut().extend(entry_li);
            }
          }
        }
        Some(cdcpb::event::Body::ResolvedTs(ts)) => {
          if region_active {
            region_resolved_li.push((region_event.region_id, ts));
          }
        }
        Some(cdcpb::event::Body::Error(error)) => {
          // Recover immediately so a child event later in this frame sees the
          // rewritten registry instead of the retired parent.
          self
            .recover_region(region_event.region_id, &error, req)
            .await?;
        }
        Some(cdcpb::event::Body::LongTxn(_)) | None => {}
      }
    }
    if !rest_event_li.is_empty() {
      // The frame is not finished: every watermark waits on the last chunk.
      self
        .pending_li
        .borrow_mut()
        .push_front(StoreMsg::Event(PendingFrame {
          event_li: rest_event_li,
          resolved_ts,
          region_resolved_li,
        }));
      return Ok(());
    }
    if let Some(resolved) = resolved_ts.as_ref() {
      self.note_resolved(resolved.ts);
      for region_id in &resolved.region_li {
        if self.region_map.borrow().contains_key(region_id) {
          region_resolved_li.push((*region_id, resolved.ts));
        }
      }
    }
    self
      .region_resolved_buf_li
      .borrow_mut()
      .extend(region_resolved_li);
    Ok(())
  }

  /// Folds one store watermark into the retained minimum.
  fn note_resolved(&self, ts: u64) {
    let current = self.resolved_buf_ts.get();
    self
      .resolved_buf_ts
      .set(if current == 0 { ts } else { current.min(ts) });
  }
}
