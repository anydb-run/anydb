//! Live HTTP/2 connections of one client and their idle sweep.

use std::{cell::Cell, rc::Rc};
#[cfg(feature = "fs")]
use std::{
  io::{Error as StdIoError, ErrorKind as StdIoErrorKind},
  time::Duration,
};

#[cfg(feature = "fs")]
use hio_buf::{BufPool, LocalBuf, LocalBufMut, Slice};
use hio_ctrl::SingleFlight;
use hio_exec::{ReclaimSlot, WeakReclaim};
#[cfg(feature = "fs")]
use hio_fs::File;
use hio_trait::{Clock, ReclaimHook};
use ihash::{HashMap, HashMapExt};

#[cfg(feature = "fs")]
use super::response::h2_send_timed;
use super::{AlpnPolicy, Client, ClientCore, ReqDriver, conn::H2Sock};
use crate::{
  auth::{Scheme, SmolAuth},
  h2::H2Conn,
};
#[cfg(feature = "fs")]
use crate::{
  error::{ReqError, Result as ReqResult},
  h2::H2Stream,
};

/// Bytes requested from a file per HTTP/2 upload chunk.
#[cfg(feature = "fs")]
const H2_FILE_CHUNK: u64 = 16 * 1024;

/// Text reported when an upload chunk does not fit the block borrowed for it.
#[cfg(feature = "fs")]
const TXT_UPLOAD_BLOCK: &str = "upload chunk exceeds its pooled block";

/// Sentinel of an empty intrusive LRU link.
const NONE: usize = usize::MAX;

/// Slots the incremental cleanup visits per insertion.
const CLEAN_STEP_CNT: usize = 4;

/// One multiplexed connection and its intrusive LRU links.
pub(super) struct H2Entry<D: ReqDriver> {
  /// Live multiplexed connection.
  conn: Rc<H2Conn<H2Sock<D>>>,
  /// Timestamp of the last tick that saw no active stream, or `0` while busy.
  idle_ns: Cell<u64>,
  /// Site key, kept inside the slot so eviction never looks it up again.
  auth: SmolAuth,
  /// Previous slot in the LRU.
  prev: Cell<usize>,
  /// Next slot in the LRU.
  next: Cell<usize>,
}

/// Dense site table of one client with an intrusive LRU over its slots.
///
/// `head` is the least recently used slot and `tail` the most recent one, so a
/// hit moves one slot with four link writes instead of scanning a queue, and
/// eviction pops `head` in O(1). Empty slots are recycled through `free_li`.
pub(super) struct H2Site<D: ReqDriver> {
  /// Dense index of every live site.
  map: HashMap<SmolAuth, usize>,
  /// Occupied slots; a `None` entry is listed in `free_li`.
  slot_li: Vec<Option<H2Entry<D>>>,
  /// Indices of removed slots, reused by the next insert.
  free_li: Vec<usize>,
  /// Least recently used slot.
  head: usize,
  /// Most recently used slot.
  tail: usize,
  /// Rotating cursor of the incremental unusable-slot cleanup.
  clean_idx: usize,
  /// Per-authority cold-connect coalescing queue.
  flight: Rc<SingleFlight<SmolAuth>>,
}

impl<D: ReqDriver> H2Site<D> {
  /// Creates an empty site table.
  pub(super) fn new() -> Self {
    Self {
      map: HashMap::new(),
      slot_li: Vec::new(),
      free_li: Vec::new(),
      head: NONE,
      tail: NONE,
      clean_idx: 0,
      flight: Rc::new(SingleFlight::new()),
    }
  }

  /// Number of live sites.
  pub(super) fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether the table holds no live site.
  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Returns the per-authority cold-connect queue.
  pub(super) fn flight(&self) -> Rc<SingleFlight<SmolAuth>> {
    Rc::clone(&self.flight)
  }

  /// Borrows the entry at `idx`.
  fn entry(&self, idx: usize) -> Option<&H2Entry<D>> {
    self.slot_li.get(idx).and_then(Option::as_ref)
  }

  /// Mutably borrows the entry at `idx`.
  fn entry_mut(&mut self, idx: usize) -> Option<&mut H2Entry<D>> {
    self.slot_li.get_mut(idx).and_then(Option::as_mut)
  }

  /// Unlinks the occupied slot at `idx` from the LRU.
  fn unlink(&mut self, idx: usize) {
    let Some((prev, next)) = self.entry(idx).map(|e| (e.prev.get(), e.next.get())) else {
      return;
    };
    if prev == NONE {
      self.head = next;
    } else if let Some(entry) = self.entry(prev) {
      entry.next.set(next);
    }
    if next == NONE {
      self.tail = prev;
    } else if let Some(entry) = self.entry(next) {
      entry.prev.set(prev);
    }
    if let Some(entry) = self.entry_mut(idx) {
      entry.prev.set(NONE);
      entry.next.set(NONE);
    }
  }

  /// Appends the occupied slot at `idx` as the most recently used one.
  fn push_back(&mut self, idx: usize) {
    let tail = self.tail;
    if let Some(entry) = self.entry_mut(idx) {
      entry.prev.set(tail);
      entry.next.set(NONE);
    }
    if tail == NONE {
      self.head = idx;
    } else if let Some(entry) = self.entry_mut(tail) {
      entry.next.set(idx);
    }
    self.tail = idx;
  }

  /// Marks the occupied slot at `idx` as the most recently used one.
  fn touch(&mut self, idx: usize) {
    if self.tail == idx {
      return;
    }
    self.unlink(idx);
    self.push_back(idx);
  }

  /// Removes the occupied slot at `idx` and recycles its index.
  pub(super) fn remove(&mut self, idx: usize) {
    self.unlink(idx);
    let Some(entry) = self.slot_li.get_mut(idx).and_then(Option::take) else {
      return;
    };
    self.map.remove(&entry.auth);
    self.free_li.push(idx);
  }

  /// Stores `entry` in a free slot and returns its index.
  fn alloc(&mut self, entry: H2Entry<D>) -> usize {
    match self.free_li.pop() {
      Some(idx) => {
        self.slot_li[idx] = Some(entry);
        idx
      }
      None => {
        self.slot_li.push(Some(entry));
        self.slot_li.len() - 1
      }
    }
  }

  /// Records `conn` as the connection of `auth`, replacing any previous entry.
  pub(super) fn insert(&mut self, auth: &SmolAuth, conn: Rc<H2Conn<H2Sock<D>>>) {
    if let Some(idx) = self.map.get(auth).copied() {
      self.remove(idx);
    }
    let idx = self.alloc(H2Entry {
      conn,
      idle_ns: Cell::new(0),
      auth: auth.clone(),
      prev: Cell::new(NONE),
      next: Cell::new(NONE),
    });
    self.map.insert(auth.clone(), idx);
    self.push_back(idx);
  }

  /// Returns a usable connection for `auth`, moving the site to the MRU end.
  ///
  /// An unusable entry is dropped on the way out, so the caller never sees a
  /// closed connection from the table.
  pub(super) fn lookup(&mut self, auth: &SmolAuth) -> Option<Rc<H2Conn<H2Sock<D>>>> {
    let idx = *self.map.get(auth)?;
    let conn = {
      let entry = self.entry(idx)?;
      if entry.conn.is_usable() {
        entry.idle_ns.set(0);
        Some(Rc::clone(&entry.conn))
      } else {
        None
      }
    };
    match conn {
      Some(conn) => {
        self.touch(idx);
        Some(conn)
      }
      None => {
        self.remove(idx);
        None
      }
    }
  }

  /// Removes the least recently used site, returning whether one existed.
  pub(super) fn evict_front(&mut self) -> bool {
    if self.head == NONE {
      return false;
    }
    self.remove(self.head);
    true
  }

  /// Drops up to `budget` unusable entries from the rotating cursor.
  pub(super) fn clean_unusable(&mut self, budget: usize) {
    let len = self.slot_li.len();
    if len == 0 {
      self.clean_idx = 0;
      return;
    }
    let mut left = budget.min(len);
    while left > 0 {
      if self.clean_idx >= self.slot_li.len() {
        self.clean_idx = 0;
      }
      let idx = self.clean_idx;
      if self.slot_li[idx]
        .as_ref()
        .is_some_and(|entry| !entry.conn.is_usable())
      {
        self.remove(idx);
      }
      self.clean_idx += 1;
      left -= 1;
    }
    if self.clean_idx >= self.slot_li.len() {
      self.clean_idx = 0;
    }
  }
}

impl<D: ReqDriver, C: Clock + 'static> ClientCore<D, C> {
  /// Registers the 1 Hz sweep that retires idle HTTP/2 connections.
  ///
  /// The call is idempotent and needs an entered core context, so the request
  /// path repeats it cheaply until the first registration succeeds.
  pub(super) fn register_sweep(self: &Rc<Self>) {
    if self.sweep.is_armed() {
      return;
    }
    let hook = Rc::new(H2Sweep {
      slot: WeakReclaim::new(self),
      registration: ReclaimSlot::new(),
    });
    let dyn_hook: Rc<dyn ReclaimHook> = Rc::clone(&hook) as Rc<dyn ReclaimHook>;
    if let Ok(id) = self.sweep.arm(dyn_hook) {
      hook.registration.track(id);
    }
  }

  /// Retires multiplexed connections that stayed idle past the pool timeout.
  ///
  /// A connection with an active stream stays; the first tick that sees it idle
  /// stamps the moment, so the timeout is measured from the end of the last
  /// exchange rather than from the last request. The sweep visits every slot
  /// once and unlinks a retired entry in place.
  fn sweep_h2(&self, now_ns: u64) {
    let ttl_ns = self.h1_pool.cfg().idle_timeout_ns();
    let mut site = self.h2_site.borrow_mut();
    for idx in 0..site.slot_li.len() {
      let remove = match site.slot_li[idx].as_ref() {
        None => false,
        Some(entry) if !entry.conn.is_usable() => true,
        Some(entry) if entry.conn.active_cnt() != 0 => {
          entry.idle_ns.set(0);
          false
        }
        Some(entry) => {
          let idle = entry.idle_ns.get();
          if idle == 0 {
            entry.idle_ns.set(now_ns.max(1));
            false
          } else {
            now_ns.saturating_sub(idle) >= ttl_ns
          }
        }
      };
      if remove {
        site.remove(idx);
      }
    }
  }
}

impl<D: ReqDriver, C: Clock + 'static> Client<D, C> {
  /// Whether HTTP/2 may serve `auth` under the configured policy.
  pub(super) fn h2_allowed(&self, auth: &SmolAuth) -> bool {
    match auth.scheme() {
      Scheme::Http => self.core.cfg.alpn == AlpnPolicy::H2PriorKnowledge,
      Scheme::Https => self.core.cfg.alpn != AlpnPolicy::Http1Only,
    }
  }

  /// Returns a usable multiplexed connection for `auth`.
  pub(super) fn h2_lookup(&self, auth: &SmolAuth) -> Option<Rc<H2Conn<H2Sock<D>>>> {
    self.core.h2_site.borrow_mut().lookup(auth)
  }

  /// Records `conn` as the multiplexed connection of `auth`.
  ///
  /// The table is bounded by [`PoolCfg::max_h2_site`](crate::PoolCfg):
  /// unusable entries are dropped first and the least recently used live site
  /// is evicted if every entry is still healthy. A connection kept alive by an
  /// active stream stays open until that stream releases its handle.
  pub(super) fn h2_store(&self, auth: &SmolAuth, conn: Rc<H2Conn<H2Sock<D>>>) {
    let max = self.core.h1_pool.cfg().max_h2_site();
    let mut site = self.core.h2_site.borrow_mut();
    site.clean_unusable(CLEAN_STEP_CNT);
    while site.len() >= max {
      if !site.evict_front() {
        return;
      }
    }
    site.insert(auth, conn);
  }

  /// Number of live HTTP/2 connections.
  #[inline]
  pub fn h2_conn_cnt(&self) -> usize {
    self.core.h2_site.borrow().len()
  }
}

/// 1 Hz hook that retires the idle multiplexed connections of one client.
struct H2Sweep<D: ReqDriver, C: Clock + 'static> {
  /// Weak client target.
  slot: WeakReclaim<ClientCore<D, C>>,
  /// Registration removed by the tick that finds the client gone.
  registration: ReclaimSlot,
}

impl<D: ReqDriver, C: Clock + 'static> ReclaimHook for H2Sweep<D, C> {
  fn on_reclaim(&self, now_ns: u64) {
    self.slot.on_reclaim(now_ns);
    if !self.slot.is_alive() {
      self.registration.disarm();
    }
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.slot.has_reclaim()
  }

  #[inline]
  fn is_alive(&self) -> bool {
    self.slot.is_alive()
  }
}

impl<D: ReqDriver, C: Clock + 'static> ReclaimHook for ClientCore<D, C> {
  fn on_reclaim(&self, now_ns: u64) {
    if self.h2_site.borrow().is_empty() {
      return;
    }
    self.sweep_h2(now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    !self.h2_site.borrow().is_empty()
  }
}

/// Borrowed file byte range uploaded over HTTP/2.
#[cfg(feature = "fs")]
pub(super) struct H2FileSlice<'a, D: ReqDriver> {
  /// Open file handle.
  pub(super) file: &'a File<D>,
  /// Starting byte offset.
  pub(super) offset: u64,
  /// Byte count to upload.
  pub(super) len: u64,
}

/// Reads one upload chunk into a buffer of `want` bytes.
///
/// A chunk the pool can serve borrows one of its blocks for the duration of the
/// write, so a steady upload neither allocates nor zero-fills a fresh block per
/// chunk. The read is narrowed to `want` bytes, so a pooled block larger than
/// the chunk never reads past the requested range.
#[cfg(feature = "fs")]
async fn read_upload_chunk<D: ReqDriver>(
  file: &File<D>,
  pos: u64,
  want: usize,
  pool: &BufPool,
) -> ReqResult<(LocalBuf, usize)> {
  if let Some(pooled) = pool.alloc_for(want) {
    let view = Slice::new_mut(pooled, 0, want).map_err(|_| {
      ReqError::Io(StdIoError::new(
        StdIoErrorKind::InvalidInput,
        TXT_UPLOAD_BLOCK,
      ))
    })?;
    let (res, view) = file.read_at(view, pos).await;
    let got = res?;
    let mut pooled = view.into_inner();
    pooled.truncate(got);
    return Ok((pooled.freeze(), got));
  }
  let buf = LocalBufMut::with_shared_cap(want);
  let (res, buf) = file.read_at(buf, pos).await;
  let got = res?;
  Ok((buf.freeze(), got))
}

/// Uploads a file range over one HTTP/2 stream.
#[cfg(feature = "fs")]
pub(super) async fn send_file_h2<D: ReqDriver>(
  slice: H2FileSlice<'_, D>,
  conn: &H2Conn<H2Sock<D>>,
  stream: &mut H2Stream,
  read_timeout: Option<Duration>,
  pool: &BufPool,
) -> ReqResult<()> {
  let H2FileSlice { file, offset, len } = slice;
  let end = offset.saturating_add(len);
  let mut pos = offset;
  while pos < end {
    let want = (end - pos).min(H2_FILE_CHUNK) as usize;
    let (buf, got) = read_upload_chunk(file, pos, want, pool).await?;
    if got == 0 {
      return Err(ReqError::UnexpectedEof);
    }
    pos += got as u64;
    let last = pos >= end;
    h2_send_timed(conn, stream, buf, last, read_timeout).await?;
  }
  if len == 0 {
    h2_send_timed(conn, stream, LocalBuf::new(), true, read_timeout).await?;
  }
  Ok(())
}
