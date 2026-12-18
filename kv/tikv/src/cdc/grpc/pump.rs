//! Store-stream ownership, decoded frame buffering and the read pump.

use std::{cell::RefCell, rc::Rc};

use anydb_grpc::{GrpcReceiver, GrpcSender};
use anydb_kv_proto::cdcpb;
use hio::{
  JoinHandle,
  sync::mpsc::{Receiver, Sender},
};
use ihash::HashSet;

/// One frame handed from a store read pump to the next poll.
///
/// The store watermark and the per-region resolutions decoded from earlier
/// chunks of one frame stay with the remaining events, so the watermark is only
/// published once the last chunk was fully processed.
pub(super) struct PendingFrame {
  /// Region events still to project.
  pub(super) event_li: Vec<cdcpb::Event>,
  /// Store watermark of the whole frame.
  pub(super) resolved_ts: Option<cdcpb::ResolvedTs>,
  /// Per-region resolutions decoded from earlier chunks of the same frame.
  pub(super) region_resolved_li: Vec<(u64, u64)>,
}

impl PendingFrame {
  /// Splits one decoded event into its frame fields.
  pub(super) fn new(event: cdcpb::ChangeDataEvent) -> Self {
    Self {
      event_li: event.event_li,
      resolved_ts: event.resolved_ts,
      region_resolved_li: Vec::new(),
    }
  }
}

/// One frame handed from a store read pump to the next poll.
pub(super) enum StoreMsg {
  /// One decoded frame, possibly with events retained for a later chunk.
  Event(PendingFrame),
  /// The stream `gen_id` of `store_id` ended or failed and must be reopened.
  Closed { store_id: u64, gen_id: u64 },
}

/// One live `EventFeedV2` stream and the regions registered on it.
pub(super) struct StoreStream {
  pub(super) sender: Rc<GrpcSender>,
  pub(super) region_id_set: HashSet<u64>,
  /// Generation that distinguishes this stream from a later replacement.
  pub(super) gen_id: u64,
  pub(super) pump: JoinHandle<()>,
}

impl Drop for StoreStream {
  fn drop(&mut self) {
    // A replaced or deregistered store must not leave its reader running on a
    // stream nobody reads anymore.
    self.pump.cancel();
  }
}

/// Owns the event receiver while a poll waits and returns it on drop.
///
/// Taking the receiver out of its cell keeps `poll_commit` free of a `RefCell`
/// borrow across an await, and the destructor restores it even when the poll
/// future is cancelled, so a cancelled poll never closes the event channel.
pub(super) struct RxGuard<'a> {
  slot: &'a RefCell<Option<Receiver<StoreMsg>>>,
  rx: Option<Receiver<StoreMsg>>,
}

impl<'a> RxGuard<'a> {
  pub(super) fn take(slot: &'a RefCell<Option<Receiver<StoreMsg>>>) -> Self {
    Self {
      slot,
      rx: slot.borrow_mut().take(),
    }
  }

  pub(super) async fn recv(&mut self) -> Option<StoreMsg> {
    self.rx.as_mut()?.recv().await
  }

  pub(super) fn try_recv(&mut self) -> Option<StoreMsg> {
    self.rx.as_mut()?.try_recv().ok()
  }
}

impl Drop for RxGuard<'_> {
  fn drop(&mut self) {
    if let Some(rx) = self.rx.take() {
      *self.slot.borrow_mut() = Some(rx);
    }
  }
}

/// Decodes one store stream until it ends, then reports the closed store.
pub(super) async fn pump_store(
  store_id: u64,
  gen_id: u64,
  mut receiver: GrpcReceiver,
  tx: Sender<StoreMsg>,
) {
  loop {
    let msg = match receiver.recv_msg::<cdcpb::ChangeDataEvent>().await {
      Ok(event) => StoreMsg::Event(PendingFrame::new(event)),
      Err(_) => StoreMsg::Closed { store_id, gen_id },
    };
    let closed = matches!(msg, StoreMsg::Closed { .. });
    // A full queue parks the pump in FIFO order; the receiver closed when the
    // source is gone, which ends the pump instead of leaving it blocked.
    if tx.send(msg).await.is_err() {
      return;
    }
    if closed {
      return;
    }
  }
}
