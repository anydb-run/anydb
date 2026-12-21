//! Persistent bidirectional `QueryRegion` micro-batch driver.
//!
//! Concurrent callers on one core enqueue key, predecessor-key and region-id
//! lookups into a shared ordered pipeline. The resident driver concatenates all
//! queued lookups that fit one frame and sends them over a persistent stream,
//! rotating across the discovered router or PD endpoints. A broken stream or a
//! response whose map lengths do not match the request is discarded and the
//! affected frame is retried once after rediscovery.

use core::mem::size_of;
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  rc::{Rc, Weak},
};

use anydb_base::TimeoutKind;
use anydb_grpc::{GrpcChannel, GrpcError, GrpcReceiver, GrpcSender};
use anydb_kv_proto::pdpb;
use hio::{
  sync::{Notify, mpsc},
  time::{timeout_at, try_now_ns},
};

use super::{client::QUERY_RPC_TIMEOUT, client_util::check_header};
use crate::error::{KvError, KvResult};

/// Maximum lookups merged into one QueryRegion frame.
const MAX_BATCH_LOOKUP: usize = 256;
/// Maximum encoded key bytes merged into one QueryRegion frame.
const MAX_BATCH_KEY_BYTE: usize = 512 * 1024;

/// Runtime clock in nanoseconds, or zero without an executor.
#[inline]
fn now_ns() -> u64 {
  try_now_ns().unwrap_or(0)
}

/// Reports a frame timeout with the statement timeout category.
#[inline]
fn timeout_error() -> KvError {
  KvError::Timeout(TimeoutKind::Statement)
}

/// One discoverable serving endpoint of the QueryRegion stream.
#[derive(Clone)]
pub(super) struct QueryCandidate {
  /// Canonical `host:port` identity of the endpoint.
  pub(super) addr: String,
  /// Connected channel used to open streams.
  pub(super) channel: Rc<GrpcChannel>,
  /// Wire path of the QueryRegion method on this endpoint.
  pub(super) path: &'static str,
}

/// One queued QueryRegion call.
struct QueryCall {
  need_bucket: bool,
  id_li: Vec<u64>,
  key_li: Vec<Vec<u8>>,
  prev_key_li: Vec<Vec<u8>>,
  header: pdpb::RequestHeader,
  tx: mpsc::Sender<KvResult<pdpb::QueryRegionResponse>>,
  deadline_ns: u64,
  retry_cnt: u8,
}

/// Shared queue of the resident QueryRegion driver.
pub(super) struct QueryPipe {
  queue: RefCell<VecDeque<QueryCall>>,
  notify: Notify,
  cursor: Cell<usize>,
}

impl QueryPipe {
  /// Creates an empty pipeline.
  pub(super) fn new() -> Rc<Self> {
    Rc::new(Self {
      queue: RefCell::new(VecDeque::new()),
      notify: Notify::new(),
      cursor: Cell::new(0),
    })
  }

  /// Enqueues one call and wakes the resident driver.
  pub(super) fn enqueue(
    &self,
    req: pdpb::QueryRegionRequest,
    deadline_ns: u64,
  ) -> mpsc::Receiver<KvResult<pdpb::QueryRegionResponse>> {
    let (tx, rx) = mpsc::channel(1);
    self.queue.borrow_mut().push_back(QueryCall {
      need_bucket: req.need_bucket,
      id_li: req.id_li,
      key_li: req.key_li,
      prev_key_li: req.prev_key_li,
      header: req.header.unwrap_or_default(),
      tx,
      deadline_ns,
      retry_cnt: 0,
    });
    self.notify.notify_one();
    rx
  }
}

/// Operations the QueryRegion driver needs from the owning PD client.
pub(super) trait QueryHost: Sized + 'static {
  /// Current QueryRegion candidates in round-robin order.
  fn query_candidate_li(&self) -> Vec<QueryCandidate>;
  /// Rediscovers the serving PD leader, router pool or TSO endpoints.
  fn query_refresh(&self) -> impl Future<Output = KvResult<()>>;
  /// Cools down one failed router endpoint.
  fn query_mark_failure(&self, _candidate: &QueryCandidate) {}
}

/// One persistent bidirectional stream bound to one candidate.
struct QueryStream {
  sender: GrpcSender,
  receiver: GrpcReceiver,
}

/// Request slices of one call inside a merged QueryRegion frame.
struct CallShape {
  key_start: usize,
  key_len: usize,
  prev_start: usize,
  prev_len: usize,
  id_li: Vec<u64>,
}

/// Starts the resident driver until the owning client is dropped.
pub(super) async fn drive<H: QueryHost>(weak: Weak<H>, pipe: Rc<QueryPipe>) {
  let mut stream_li: Vec<Option<QueryStream>> = Vec::new();
  let mut endpoint_key_li: Vec<(String, &'static str)> = Vec::new();
  loop {
    prune_queue(&pipe);
    if pipe.queue.borrow().is_empty() {
      pipe.notify.notified().await;
      continue;
    }
    let Some(host) = weak.upgrade() else {
      fail_all(&pipe, &KvError::RegionError("pd client closed"));
      return;
    };
    let candidate_li = host.query_candidate_li();
    let endpoint_li: Vec<(String, &'static str)> = candidate_li
      .iter()
      .map(|candidate| (candidate.addr.clone(), candidate.path))
      .collect();
    if endpoint_li != endpoint_key_li {
      // Endpoint identity changed: drop old streams so the next frame opens
      // on the freshly discovered serving endpoint pool.
      stream_li = (0..candidate_li.len()).map(|_| None).collect();
      endpoint_key_li = endpoint_li;
    }
    if candidate_li.is_empty() {
      let batch = drain_all(&pipe);
      if batch.is_empty() {
        continue;
      }
      retry_or_fail(&weak, &pipe, batch, &KvError::RegionError("no query region endpoint"), true).await;
      continue;
    }
    let (batch, req, shape) = take_batch(&pipe);
    if batch.is_empty() {
      continue;
    }
    let now = now_ns();
    let max_deadline = batch
      .iter()
      .map(|call| call.deadline_ns)
      .max()
      .unwrap_or_else(|| now.saturating_add(1));
    let timeout_cap = u64::try_from(QUERY_RPC_TIMEOUT.as_nanos()).unwrap_or(u64::MAX);
    let deadline = max_deadline.min(now.saturating_add(timeout_cap));
    if deadline <= now {
      fail_calls(batch, &timeout_error());
      continue;
    }
    let idx = pipe.cursor.get() % candidate_li.len();
    pipe.cursor.set(idx.wrapping_add(1));
    let candidate = &candidate_li[idx];
    if stream_li.len() < candidate_li.len() {
      stream_li.resize_with(candidate_li.len(), || None);
    }
    if stream_li[idx].is_none() {
      match candidate.channel.bidi_stream(candidate.path, &[]) {
        Ok((sender, receiver)) => {
          stream_li[idx] = Some(QueryStream { sender, receiver });
        }
        Err(error) => {
          host.query_mark_failure(candidate);
          let error = KvError::from(error);
          retry_or_fail(&weak, &pipe, batch, &error, false).await;
          continue;
        }
      }
    }
    let sent = {
      let Some(active) = stream_li[idx].as_mut() else {
        continue;
      };
      match timeout_at(deadline, active.sender.send_msg(&req)).await {
        Ok(result) => result,
        Err(_) => {
          stream_li[idx] = None;
          fail_calls(batch, &timeout_error());
          continue;
        }
      }
    };
    if let Err(error) = sent {
      stream_li[idx] = None;
      host.query_mark_failure(candidate);
      retry_or_fail(&weak, &pipe, batch, &KvError::from(error), false).await;
      continue;
    }
    let received = {
      let Some(active) = stream_li[idx].as_mut() else {
        continue;
      };
      timeout_at(
        deadline,
        active.receiver.recv_msg::<pdpb::QueryRegionResponse>(),
      )
      .await
    };
    let received = match received {
      Ok(result) => result,
      Err(_) => {
        stream_li[idx] = None;
        fail_calls(batch, &timeout_error());
        continue;
      }
    };
    let resp = match received {
      Ok(resp) => resp,
      Err(error) => {
        stream_li[idx] = None;
        let is_timeout = matches!(error, GrpcError::Timeout(_));
        let error = KvError::from(error);
        if is_timeout {
          fail_calls(batch, &error);
        } else {
          host.query_mark_failure(candidate);
          retry_or_fail(&weak, &pipe, batch, &error, false).await;
        }
        continue;
      }
    };
    if let Err(error) = check_header(resp.header.as_ref()) {
      stream_li[idx] = None;
      host.query_mark_failure(candidate);
      retry_or_fail(&weak, &pipe, batch, &error, false).await;
      continue;
    }
    match split_response(&resp, &shape) {
      Ok(resp_li) => {
        let now = now_ns();
        for (call, resp) in batch.into_iter().zip(resp_li) {
          if call.deadline_ns <= now {
            let _ = call.tx.try_send(Err(timeout_error()));
          } else {
            let _ = call.tx.try_send(Ok(resp));
          }
        }
      }
      Err(error) => {
        // A length mismatch means the stream delivered a frame that cannot
        // belong to this ordered request; discard the stream and retry once.
        stream_li[idx] = None;
        host.query_mark_failure(candidate);
        retry_or_fail(&weak, &pipe, batch, &error, false).await;
      }
    }
  }
}

/// Drains queued calls into one bounded merged request and records one output
/// slice per call.
fn take_batch(
  pipe: &Rc<QueryPipe>,
) -> (Vec<QueryCall>, pdpb::QueryRegionRequest, Vec<CallShape>) {
  let mut batch = Vec::new();
  let mut key_li = Vec::new();
  let mut prev_key_li = Vec::new();
  let mut id_li = Vec::new();
  let mut need_bucket = false;
  let mut header = pdpb::RequestHeader::default();
  let mut shape = Vec::new();
  let mut key_bytes = 0_usize;
  let mut lookup_cnt = 0_usize;
  loop {
    let now = now_ns();
    let next = {
      let mut queue = pipe.queue.borrow_mut();
      match queue.front() {
        Some(call) if call.tx.is_closed() || call.deadline_ns <= now => queue.pop_front(),
        Some(call)
          if !batch.is_empty()
            && (lookup_cnt.saturating_add(call_lookup_cnt(call)) > MAX_BATCH_LOOKUP
              || key_bytes.saturating_add(call_key_byte(call)) > MAX_BATCH_KEY_BYTE) =>
        {
          None
        }
        Some(_) => queue.pop_front(),
        None => None,
      }
    };
    let Some(call) = next else {
      break;
    };
    if call.tx.is_closed() || call.deadline_ns <= now_ns() {
      let _ = call.tx.try_send(Err(timeout_error()));
      continue;
    }
    if batch.is_empty() {
      header = call.header.clone();
    }
    need_bucket |= call.need_bucket;
    let key_start = key_li.len();
    let prev_start = prev_key_li.len();
    key_bytes = key_bytes.saturating_add(call_key_byte(&call));
    lookup_cnt = lookup_cnt.saturating_add(call_lookup_cnt(&call));
    key_li.extend(call.key_li.iter().cloned());
    prev_key_li.extend(call.prev_key_li.iter().cloned());
    id_li.extend(call.id_li.iter().cloned());
    shape.push(CallShape {
      key_start,
      key_len: call.key_li.len(),
      prev_start,
      prev_len: call.prev_key_li.len(),
      id_li: call.id_li.clone(),
    });
    batch.push(call);
  }
  let req = pdpb::QueryRegionRequest {
    header: Some(header),
    need_bucket,
    id_li,
    key_li,
    prev_key_li,
  };
  (batch, req, shape)
}

/// Number of key, predecessor-key and id lookups in one call.
fn call_lookup_cnt(call: &QueryCall) -> usize {
  call
    .key_li
    .len()
    .saturating_add(call.prev_key_li.len())
    .saturating_add(call.id_li.len())
}

/// Total encoded key bytes carried by one call.
fn call_key_byte(call: &QueryCall) -> usize {
  call
    .key_li
    .iter()
    .chain(call.prev_key_li.iter())
    .map(Vec::len)
    .sum::<usize>()
    .saturating_add(size_of::<u64>() * call.id_li.len())
}

/// Drains the whole queue when no endpoint can serve it.
fn drain_all(pipe: &Rc<QueryPipe>) -> Vec<QueryCall> {
  let mut out = Vec::new();
  let mut queue = pipe.queue.borrow_mut();
  while let Some(call) = queue.pop_front() {
    out.push(call);
  }
  out
}

/// Splits one merged response into one response per call.
fn split_response(
  resp: &pdpb::QueryRegionResponse,
  shape: &[CallShape],
) -> KvResult<Vec<pdpb::QueryRegionResponse>> {
  let total_key: usize = shape.iter().map(|entry| entry.key_len).sum();
  let total_prev: usize = shape.iter().map(|entry| entry.prev_len).sum();
  if resp.key_id_map.len() != total_key || resp.prev_key_id_map.len() != total_prev {
    return Err(KvError::RegionError("query region response map mismatch"));
  }
  let mut out = Vec::with_capacity(shape.len());
  for entry in shape {
    let key_end = entry.key_start.saturating_add(entry.key_len);
    let prev_end = entry.prev_start.saturating_add(entry.prev_len);
    let key_id_map = resp
      .key_id_map
      .get(entry.key_start..key_end)
      .ok_or(KvError::RegionError("query region key map out of range"))?
      .to_vec();
    let prev_key_id_map = resp
      .prev_key_id_map
      .get(entry.prev_start..prev_end)
      .ok_or(KvError::RegionError("query region prev key map out of range"))?
      .to_vec();
    let mut regions_by_id = BTreeMap::new();
    for id in key_id_map
      .iter()
      .chain(prev_key_id_map.iter())
      .chain(entry.id_li.iter())
    {
      if let Some(region) = resp.regions_by_id.get(id) {
        regions_by_id.entry(*id).or_insert_with(|| region.clone());
      }
    }
    out.push(pdpb::QueryRegionResponse {
      header: resp.header.clone(),
      key_id_map,
      prev_key_id_map,
      regions_by_id,
    });
  }
  Ok(out)
}

/// Retries or fails one batch after a retryable transport failure.
///
/// The first failure reopens the stream without rediscovery so a clean stream
/// break recovers immediately. The second failure refreshes the serving
/// endpoint pool before the final attempt, covering leader, router and primary
/// failover.
async fn retry_or_fail<H: QueryHost>(
  weak: &Weak<H>,
  pipe: &Rc<QueryPipe>,
  batch: Vec<QueryCall>,
  error: &KvError,
  refresh: bool,
) {
  let mut retry_li = VecDeque::new();
  let mut need_refresh = refresh;
  for mut call in batch {
    if call.tx.is_closed() {
      continue;
    }
    if call.retry_cnt >= 2 {
      let _ = call.tx.try_send(Err(error.duplicate()));
    } else {
      if call.retry_cnt >= 1 {
        need_refresh = true;
      }
      call.retry_cnt = call.retry_cnt.saturating_add(1);
      retry_li.push_back(call);
    }
  }
  if retry_li.is_empty() {
    return;
  }
  if need_refresh {
    let Some(host) = weak.upgrade() else {
      fail_retry(retry_li, &KvError::RegionError("pd client closed"));
      return;
    };
    if let Err(refresh_error) = host.query_refresh().await {
      fail_retry(retry_li, &refresh_error);
      return;
    }
  }
  let mut queue = pipe.queue.borrow_mut();
  for call in retry_li.into_iter().rev() {
    queue.push_front(call);
  }
  drop(queue);
  pipe.notify.notify_one();
}

/// Fails every call of one batch with `error`.
fn fail_calls(batch: Vec<QueryCall>, error: &KvError) {
  for call in batch {
    let _ = call.tx.try_send(Err(error.duplicate()));
  }
}

/// Fails every call in a retry deque.
fn fail_retry(retry_li: VecDeque<QueryCall>, error: &KvError) {
  for call in retry_li {
    let _ = call.tx.try_send(Err(error.duplicate()));
  }
}

/// Fails every queued call.
fn fail_all(pipe: &Rc<QueryPipe>, error: &KvError) {
  let mut queue = pipe.queue.borrow_mut();
  while let Some(call) = queue.pop_front() {
    let _ = call.tx.try_send(Err(error.duplicate()));
  }
}

/// Drops closed or expired calls from the front of the queue.
fn prune_queue(pipe: &Rc<QueryPipe>) {
  let now = now_ns();
  let mut queue = pipe.queue.borrow_mut();
  let len = queue.len();
  for _ in 0..len {
    let Some(call) = queue.pop_front() else {
      return;
    };
    if call.tx.is_closed() || call.deadline_ns <= now {
      let _ = call.tx.try_send(Err(timeout_error()));
    } else {
      queue.push_back(call);
    }
  }
}
