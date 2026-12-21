//! Frame projection: rows are retained, watermarks wait for the last chunk.

use anydb_kv_proto::cdcpb;

use super::{EVENT_REGION_MAX, EVENT_ROW_BATCH_MAX, GrpcCdcSource, PendingFrame, StoreMsg};
use crate::{cdc::CdcPollReq, error::KvResult};

/// Keeps the unconsumed remainder of one frame at the queue head.
///
/// `poll_commit` takes the frame off `pending_li` before projecting it; if a
/// region recovery fails or this future is cancelled mid-frame, every event
/// not yet fully consumed is pushed back so the next poll can replay it.
struct FrameGuard<'a> {
  source: &'a GrpcCdcSource,
  frame: Option<PendingFrame>,
  next: usize,
  armed: bool,
}

impl<'a> FrameGuard<'a> {
  fn new(source: &'a GrpcCdcSource, frame: PendingFrame) -> Self {
    Self {
      source,
      frame: Some(frame),
      next: 0,
      armed: true,
    }
  }

  fn frame_mut(&mut self) -> Option<&mut PendingFrame> {
    self.frame.as_mut()
  }

  fn frame_len(&self) -> usize {
    self.frame.as_ref().map_or(0, |frame| frame.event_li.len())
  }

  fn event_mut(&mut self, index: usize) -> Option<&mut cdcpb::Event> {
    self
      .frame
      .as_mut()
      .and_then(|frame| frame.event_li.get_mut(index))
  }

  fn take_frame(&mut self) -> Option<PendingFrame> {
    self.armed = false;
    self.frame.take()
  }
}

impl Drop for FrameGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let Some(mut frame) = self.frame.take() else {
      return;
    };
    if self.next >= frame.event_li.len() {
      return;
    }
    frame.event_li.drain(..self.next);
    self
      .source
      .pending_li
      .borrow_mut()
      .push_front(StoreMsg::Event(frame));
  }
}

impl GrpcCdcSource {
  /// Decodes one buffered frame into the retained output buffers.
  ///
  /// Rows are stored on `self` as they are decoded, while every watermark of
  /// the frame is held on the remaining chunk so a failure, a cancellation or a
  /// split can never advance the checkpoint past events that were not
  /// delivered yet. The unconsumed tail stays at the queue head until the whole
  /// frame has been projected.
  pub(super) async fn ingest_event(&self, frame: PendingFrame, req: &CdcPollReq) -> KvResult<()> {
    let mut guard = FrameGuard::new(self, frame);
    let mut row_budget = EVENT_ROW_BATCH_MAX.saturating_sub(self.event_row_buf_li.borrow().len());
    loop {
      if guard.next >= guard.frame_len().min(EVENT_REGION_MAX) {
        break;
      }
      let index = guard.next;
      let Some(region_event) = guard.event_mut(index) else {
        break;
      };
      let region_id = region_event.region_id;
      let region_active = self.region_map.borrow().contains_key(&region_id);
      match region_event.body.as_ref() {
        Some(cdcpb::event::Body::Entries(_)) => {
          let Some(region_event) = guard.event_mut(index) else {
            break;
          };
          let Some(cdcpb::event::Body::Entries(entry_payload)) = region_event.body.take() else {
            continue;
          };
          if region_active && !entry_payload.entry_li.is_empty() {
            let mut entry_li = entry_payload.entry_li;
            if entry_li.len() > row_budget {
              let rest_li = entry_li.split_off(row_budget);
              self.event_row_buf_li.borrow_mut().extend(entry_li);
              region_event.body = Some(cdcpb::event::Body::Entries(cdcpb::EventEntries {
                entry_li: rest_li,
              }));
              break;
            }
            row_budget -= entry_li.len();
            self.event_row_buf_li.borrow_mut().extend(entry_li);
          }
        }
        Some(cdcpb::event::Body::ResolvedTs(ts)) => {
          let ts = *ts;
          if region_active
            && let Some(frame) = guard.frame_mut()
          {
            frame.region_resolved_li.push((region_id, ts));
          }
          if let Some(region_event) = guard.event_mut(index) {
            region_event.body = None;
          }
        }
        Some(cdcpb::event::Body::Error(error)) => {
          // Clone the rare error so the event body stays intact for the retry
          // guard while the recovery awaits.
          let error = error.clone();
          self.recover_region(region_id, &error, req).await?;
          if let Some(region_event) = guard.event_mut(index) {
            region_event.body = None;
          }
        }
        Some(cdcpb::event::Body::LongTxn(_)) | None => {
          if let Some(region_event) = guard.event_mut(index) {
            region_event.body = None;
          }
        }
      }
      guard.next += 1;
    }
    let Some(mut frame) = guard.take_frame() else {
      return Ok(());
    };
    if guard.next < frame.event_li.len() {
      // The frame is not finished: every watermark waits on the last chunk.
      frame.event_li.drain(..guard.next);
      self
        .pending_li
        .borrow_mut()
        .push_front(StoreMsg::Event(frame));
      return Ok(());
    }
    if let Some(resolved) = frame.resolved_ts.as_ref() {
      self.note_resolved(resolved.ts);
      for region_id in &resolved.region_li {
        if self.region_map.borrow().contains_key(region_id) {
          frame.region_resolved_li.push((*region_id, resolved.ts));
        }
      }
    }
    self
      .region_resolved_buf_li
      .borrow_mut()
      .extend(frame.region_resolved_li);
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
