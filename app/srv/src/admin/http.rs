//! Admin HTTP listener: bounded request heads and one task per connection.

use core::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  str::from_utf8,
  time::Duration,
};
use std::rc::Rc;

use anydb::RuntimeMetric;
use anydb_net::{CoreStat as ServerStat, ListenerCfg, NetConn, NetListener, Shutdown};
use anydb_usage::UsageRollup;
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  chan::{MAsyncRx, mpmc},
  net::current_net_core,
  select, spawn_local,
  sync::Gate,
  time::timeout,
};
use hio_req::{find_colon, find_lf};

use super::{AdminResponse, CoreStatReport, MetricsSnapshot, route_with_usage};
use crate::{
  error::{Error, Result},
  net_tune::{DEFER_ACCEPT_SEC, TCP_USER_TIMEOUT, keep_alive},
};

/// Largest request head the admin endpoint accepts.
const MAX_HEAD: usize = 8 * 1024;
/// Bytes requested per read.
const READ_CHUNK: usize = 2 * 1024;
/// Maximum concurrent admin connections; further peers wait in the backlog.
const MAX_ADMIN_CONN: usize = 64;
/// Deadline for one request head, so a slowloris cannot hold a task forever.
const READ_HEAD_TIMEOUT: Duration = Duration::from_secs(10);
/// Deadline for writing one rendered response.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Deadline for a best-effort response shutdown.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Shared state of one admin listener task set.
pub(crate) struct AdminState {
  /// Metrics snapshot of the topology.
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  /// Fallback runtime metrics of the admin core.
  metrics: Option<Rc<RuntimeMetric>>,
  /// Fallback listener counters of the admin core.
  stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
  /// Cross-core stat reports.
  report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
  /// Latest report of every worker core.
  report_li: Rc<RefCell<Vec<Option<CoreStatReport>>>>,
  /// Live usage rollup served by the admin endpoint.
  usage: Option<Rc<RefCell<UsageRollup>>>,
  /// Shutdown latch shared with the accept loop.
  stop: Shutdown,
}

impl AdminState {
  /// Builds admin state from per-core handles.
  pub(crate) fn new(
    snapshot: Rc<RefCell<MetricsSnapshot>>,
    metrics: Option<Rc<RuntimeMetric>>,
    stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
    report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
    usage: Option<Rc<RefCell<UsageRollup>>>,
  ) -> Self {
    let worker_core_cnt = snapshot.borrow().worker_core_cnt.max(1);
    Self {
      snapshot,
      metrics,
      stat_li,
      report_rx,
      report_li: Rc::new(RefCell::new(vec![None; worker_core_cnt])),
      usage,
      stop: Shutdown::new(),
    }
  }

  fn clone_handle(&self) -> Self {
    Self {
      snapshot: Rc::clone(&self.snapshot),
      metrics: self.metrics.clone(),
      stat_li: self.stat_li.clone(),
      report_rx: None,
      report_li: Rc::clone(&self.report_li),
      usage: self.usage.clone(),
      stop: self.stop.clone(),
    }
  }
}

/// Tracks one in-flight admin connection and releases its slot on drop.
struct ActiveGuard {
  /// Number of requests currently running.
  cnt: Rc<Cell<usize>>,
}

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    self.cnt.set(self.cnt.get().saturating_sub(1));
  }
}

/// Serves the admin endpoint with stat reports and an optional usage rollup.
///
/// # Errors
///
/// Returns a bind, accept, read or write failure.
pub(crate) async fn serve_with_report_and_usage(
  addr: SocketAddr,
  state: AdminState,
  stop: Shutdown,
) -> Result<()> {
  let mut state = state;
  state.stop = stop.clone();
  let core = current_net_core();
  let cfg = ListenerCfg {
    nodelay: true,
    tcp_defer_accept: Some(DEFER_ACCEPT_SEC),
    keep_alive: Some(keep_alive()),
    tcp_user_timeout: Some(TCP_USER_TIMEOUT),
  };
  let listener = NetListener::bind_tcp(core, addr, cfg).map_err(Error::Net)?;
  // A slow or stalled peer may only occupy its own task, never the accept
  // loop, so `/metrics`, `/healthz`, `/livez` and `/v1/usage` stay answerable.
  let active = Rc::new(Cell::new(0_usize));
  let gate = Rc::new(Gate::new());
  // A background consumer keeps the latest per-core sample: the producer uses
  // a lossy bounded queue, so draining only on request would let a stop sample
  // be dropped and `/healthz` would keep reporting the stale ready state.
  if let Some(rx) = state.report_rx.take() {
    let report_li = Rc::clone(&state.report_li);
    let snapshot = Rc::clone(&state.snapshot);
    let report_stop = stop.clone();
    spawn_local(async move {
      loop {
        match select(rx.recv(), report_stop.wait()).await {
          Either::Left(Ok(report)) => {
            // The report index is one-based, so it also publishes the actual
            // number of worker cores the pinned topology selected.
            if report.core_idx > snapshot.borrow().worker_core_cnt {
              snapshot.borrow_mut().worker_core_cnt = report.core_idx;
            }
            let index = report.core_idx.saturating_sub(1);
            let mut slot_li = report_li.borrow_mut();
            if index >= slot_li.len() {
              slot_li.resize(index + 1, None);
            }
            slot_li[index] = Some(report);
          }
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      }
    });
  }
  loop {
    let accepted = select(listener.accept_plain(), stop.wait()).await;
    let conn = match accepted {
      Either::Right(()) => break,
      Either::Left(Ok(conn)) => conn,
      Either::Left(Err(err)) => {
        return Err(Error::Net(err));
      }
    };
    let Ok(gate_guard) = gate.enter_owned() else {
      drop(conn);
      break;
    };
    if active.get() >= MAX_ADMIN_CONN {
      // Shed the excess connection; the kernel backlog remains bounded too.
      drop(conn);
      continue;
    }
    active.set(active.get() + 1);
    let permit = ActiveGuard {
      cnt: Rc::clone(&active),
    };
    let state = state.clone_handle();
    spawn_local(async move {
      let _gate = gate_guard;
      let _permit = permit;
      if let Err(err) = handle(conn, &state).await {
        log::debug!("anydbd: admin request failed: {err}");
      }
    });
  }
  gate.close().await;
  Ok(())
}

/// Handles one request/response exchange.
async fn handle(mut conn: NetConn, state: &AdminState) -> Result<()> {
  let head = match timeout(READ_HEAD_TIMEOUT, read_head(&mut conn)).await {
    Ok(Ok(HeadRead::Head(head))) => head,
    Ok(Ok(HeadRead::TooLarge)) => {
      let response = AdminResponse {
        status: 431,
        content_type: "text/plain; charset=utf-8",
        body: String::from("request head too large\n"),
      };
      return respond(&mut conn, &response, false).await;
    }
    Ok(Err(err)) => return Err(err),
    Err(_) => {
      return Err(Error::Server(String::from(
        "admin request head exceeded the read deadline",
      )));
    }
  };
  if head.is_empty() {
    return Ok(());
  }
  let (method, target) = request_line(&head);
  let mut current = state.snapshot.borrow().clone();
  let mut ready = !state.stop.hit();
  if state.report_li.borrow().iter().any(Option::is_some) {
    ready &= current.apply_report_slot_li(&state.report_li.borrow());
  } else {
    if let Some(metrics) = &state.metrics {
      current.apply_runtime(metrics);
    }
    if let Some(stat_li) = &state.stat_li {
      current.apply_stat(&stat_li.borrow());
    }
  }
  let response = {
    let usage_guard = state.usage.as_ref().map(|rollup| rollup.borrow());
    route_with_usage(target, &current, ready, usage_guard.as_deref())
  };
  respond(&mut conn, &response, method.eq_ignore_ascii_case("HEAD")).await
}

/// Writes one response and shuts the connection down.
async fn respond(conn: &mut NetConn, response: &AdminResponse, head_only: bool) -> Result<()> {
  let bytes = if head_only {
    response.encode_head()
  } else {
    response.encode()
  };
  match timeout(WRITE_TIMEOUT, conn.io.write_all(bytes)).await {
    Ok((res, _buf)) => {
      res.map_err(Error::Hio)?;
    }
    Err(_) => {
      return Err(Error::Server(String::from("admin write timed out")));
    }
  }
  if timeout(SHUTDOWN_TIMEOUT, conn.io.shutdown()).await.is_err() {
    return Err(Error::Server(String::from("admin shutdown timed out")));
  }
  Ok(())
}

/// Result of reading one request head.
enum HeadRead {
  /// Complete head bytes.
  Head(Vec<u8>),
  /// The peer sent more than [`MAX_HEAD`] bytes before ending the head.
  TooLarge,
}

/// Reads the request head, rejecting anything beyond [`MAX_HEAD`].
async fn read_head(conn: &mut NetConn) -> Result<HeadRead> {
  let mut acc = Vec::with_capacity(READ_CHUNK);
  let mut scanned = 0_usize;
  loop {
    let buf = conn.pool.alloc_for(READ_CHUNK).ok_or_else(|| {
      Error::Server(String::from(
        "admin buffer pool has no block for the request head",
      ))
    })?;
    let (res, chunk) = conn.io.read(buf).await;
    let cnt = res.map_err(Error::Hio)?;
    if cnt == 0 {
      break;
    }
    acc.extend_from_slice(&chunk.as_slice()[..cnt]);
    if acc.len() > MAX_HEAD {
      return Ok(HeadRead::TooLarge);
    }
    if head_end(&acc, &mut scanned).is_some() {
      break;
    }
  }
  Ok(HeadRead::Head(acc))
}

/// Finds the end of the HTTP head using the shared `find_lf` scanner.
fn head_end(raw: &[u8], scanned: &mut usize) -> Option<usize> {
  let mut line_start = *scanned;
  while let Some(offset) = find_lf(&raw[line_start..]) {
    let lf = line_start + offset;
    if lf == line_start || (lf == line_start + 1 && raw[line_start] == b'\r') {
      *scanned = lf + 1;
      return Some(lf + 1);
    }
    line_start = lf + 1;
  }
  *scanned = line_start;
  None
}

/// Extracts the request method and target path from a request head.
fn request_line(head: &[u8]) -> (&str, &str) {
  let line_end = find_lf(head).unwrap_or(head.len());
  let text = from_utf8(&head[..line_end]).unwrap_or("");
  let mut part_iter = text.split_ascii_whitespace();
  let method = part_iter.next().unwrap_or("");
  let target = part_iter.next().unwrap_or("");
  (method, absolute_path(target))
}

/// Strips an absolute-form scheme and authority, keeping the origin-form path.
fn absolute_path(target: &str) -> &str {
  if target.starts_with('/') {
    return target;
  }
  let Some(colon) = find_colon(target.as_bytes()) else {
    return target;
  };
  let boundary = target.find(['/', '?']).unwrap_or(target.len());
  if colon > boundary {
    return target;
  }
  let rest = &target[colon + 1..];
  let rest = rest.strip_prefix("//").unwrap_or(rest);
  match rest.find('/') {
    Some(slash) => &rest[slash..],
    None => "/",
  }
}
