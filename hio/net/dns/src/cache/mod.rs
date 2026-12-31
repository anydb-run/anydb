//! Bounded TTL answer cache with a compact LRU and in-flight coalescing.
//!
//! A successful answer is copied into a fixed-capacity slot table. Slots are
//! reused from a free list, so a cache at its bound never grows; the least
//! recently used answer leaves first. Every entry carries an absolute expiry
//! reading of the clock the cache was built with, and the 1 Hz
//! [`ReclaimHook`] drains expired entries while the core is otherwise idle.
//!
//! Two callers that ask for the same `(name, type)` at the same time share one
//! network query. The first call becomes the leader, every later call waits on
//! the leader's [`Notify`] and reads the same `Rc` result.

use core::{cell::RefCell, future::Future, hash::Hash};
use std::rc::Rc;

use hio_exec::{ReclaimSlot, SystemClock, WeakReclaim};
use hio_trait::{Clock, NS_PER_SEC, ReclaimHook};
use ihash::{HashMap, HashMapExt};

pub use self::singleflight::{Inflight, JoinRole, Singleflight};
use crate::{
  AddrList,
  codec::{AddrQType, MAX_CACHE_TTL_SEC},
  conf::normalize_name_into,
  error::{DnsError, Result},
};

mod singleflight;

/// Which negative reply a cached failure stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NegKind {
  /// The name does not exist.
  NxDomain,
  /// The name exists but has no record of the requested type.
  NoRecord,
}

impl NegKind {
  /// The error this negative entry reports.
  #[inline]
  pub(crate) const fn err(self) -> DnsError {
    match self {
      Self::NxDomain => DnsError::NxDomain,
      Self::NoRecord => DnsError::NoRecord,
    }
  }
}

/// Outcome a cache slot holds: an address list or a negative answer.
#[derive(Debug, Clone)]
pub(crate) enum Answer {
  /// Address records of a successful answer.
  Addr(Rc<AddrList>),
  /// Cached negative answer.
  Negative(NegKind),
}

/// Slot index that names no entry.
const NIL: usize = usize::MAX;
/// Number of record types a host can cache at once.
const QTYPE_CNT: usize = 2;

/// Position of `qtype` in a per-host slot array.
const fn qtype_idx(qtype: AddrQType) -> usize {
  match qtype {
    AddrQType::A => 0,
    AddrQType::Aaaa => 1,
  }
}

/// Identity of one cached or in-flight lookup.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QueryKey {
  /// Normalized lower-case host name, shared with the cache index.
  host: Rc<str>,
  /// Record type of the lookup.
  qtype: AddrQType,
}

impl QueryKey {
  /// Normalizes `host` and pairs it with `qtype`.
  ///
  /// # Errors
  ///
  /// Returns [`DnsError::InvalidName`] for an empty name, an empty label or an
  /// oversized name.
  pub fn new(host: &str, qtype: AddrQType) -> Result<Self> {
    let norm = normalize_name_into(host).ok_or(DnsError::InvalidName)?;
    Ok(Self {
      host: Rc::from(norm.name.as_ref()),
      qtype,
    })
  }

  /// Pairs an already normalized host name with `qtype`.
  ///
  /// The resolver normalizes on the stack before it reaches this point, so the
  /// name copies once, straight into the shared `Rc`, and only when a network
  /// query is unavoidable.
  #[inline]
  pub(crate) fn from_normalized(host: &str, qtype: AddrQType) -> Self {
    Self {
      host: Rc::from(host),
      qtype,
    }
  }

  /// Normalized host name.
  #[inline]
  pub fn host(&self) -> &str {
    &self.host
  }

  /// Record type of the lookup.
  #[inline]
  pub const fn qtype(&self) -> AddrQType {
    self.qtype
  }
}

/// Computes the monotonic expiry timestamp capped at [`MAX_CACHE_TTL_SEC`].
#[inline]
fn expiry_ns(now_ns: u64, ttl_sec: u32) -> u64 {
  let capped = ttl_sec.min(MAX_CACHE_TTL_SEC);
  now_ns.saturating_add(u64::from(capped).saturating_mul(NS_PER_SEC))
}

/// One entry held in the O(1) slot LRU table.
struct LruNode<K, V> {
  key: K,
  val: V,
  expire_ns: u64,
  prev: usize,
  next: usize,
}

/// O(1) bounded slot table with doubly-linked LRU order and min-expiry tracking.
struct SlotLru<K, V> {
  node_li: Vec<Option<LruNode<K, V>>>,
  vacant_li: Vec<usize>,
  head: usize,
  tail: usize,
  entry_cnt: usize,
  max_entry: usize,
  min_expire_ns: u64,
}

impl<K, V> SlotLru<K, V> {
  /// Creates an empty slot table.
  fn new(max_entry: usize) -> Self {
    Self {
      node_li: Vec::new(),
      vacant_li: Vec::new(),
      head: NIL,
      tail: NIL,
      entry_cnt: 0,
      max_entry,
      min_expire_ns: u64::MAX,
    }
  }

  #[inline]
  fn node(&self, idx: usize) -> Option<&LruNode<K, V>> {
    self.node_li.get(idx).and_then(Option::as_ref)
  }

  #[inline]
  fn node_mut(&mut self, idx: usize) -> Option<&mut LruNode<K, V>> {
    self.node_li.get_mut(idx).and_then(Option::as_mut)
  }

  /// Unlinks slot `idx` from the LRU chain.
  fn detach(&mut self, idx: usize) {
    let Some((prev, next)) = self.node(idx).map(|node| (node.prev, node.next)) else {
      return;
    };
    if prev == NIL {
      self.head = next;
    } else if let Some(prev_node) = self.node_mut(prev) {
      prev_node.next = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(next_node) = self.node_mut(next) {
      next_node.prev = prev;
    }
  }

  /// Links slot `idx` at the most recently used end.
  fn push_front(&mut self, idx: usize) {
    let head = self.head;
    let Some(node) = self.node_mut(idx) else {
      return;
    };
    node.prev = NIL;
    node.next = head;
    if head == NIL {
      self.tail = idx;
    } else if let Some(head_node) = self.node_mut(head) {
      head_node.prev = idx;
    }
    self.head = idx;
  }

  /// Moves slot `idx` to the front of the LRU chain if it is not already there.
  fn touch(&mut self, idx: usize) {
    if self.head != idx {
      self.detach(idx);
      self.push_front(idx);
    }
  }

  /// Removes slot `idx` from the LRU chain and returns its node.
  fn take_slot(&mut self, idx: usize) -> Option<LruNode<K, V>> {
    self.detach(idx);
    let node = self.node_li.get_mut(idx).and_then(Option::take)?;
    self.vacant_li.push(idx);
    self.entry_cnt = self.entry_cnt.saturating_sub(1);
    if self.entry_cnt == 0 {
      // An empty table has no expiry to wait for, so the next sweep returns
      // without walking the vacated slots.
      self.min_expire_ns = u64::MAX;
    }
    Some(node)
  }

  /// Reports whether slot `idx` is absent or expired at `now_ns`.
  fn is_expired(&self, idx: usize, now_ns: u64) -> bool {
    self.node(idx).is_none_or(|node| node.expire_ns <= now_ns)
  }

  /// Touches slot `idx` and borrows its value.
  fn touch_get(&mut self, idx: usize) -> Option<&V> {
    self.touch(idx);
    self.node(idx).map(|node| &node.val)
  }

  /// Updates an existing slot in place and promotes it to the front.
  fn update_slot(&mut self, idx: usize, val: V, expire_ns: u64) {
    if let Some(node) = self.node_mut(idx) {
      node.val = val;
      node.expire_ns = expire_ns;
    }
    self.touch(idx);
    self.min_expire_ns = self.min_expire_ns.min(expire_ns);
  }

  /// Allocates or reuses a slot for `(key, val, expire_ns)` and returns its index.
  fn alloc_slot(&mut self, key: K, val: V, expire_ns: u64) -> usize {
    let idx = match self.vacant_li.pop() {
      Some(idx) => idx,
      None => {
        let idx = self.node_li.len();
        self.node_li.push(None);
        idx
      }
    };
    self.node_li[idx] = Some(LruNode {
      key,
      val,
      expire_ns,
      prev: NIL,
      next: NIL,
    });
    self.entry_cnt += 1;
    self.min_expire_ns = self.min_expire_ns.min(expire_ns);
    self.push_front(idx);
    idx
  }

  /// Drops least-recently-used slots until `entry_cnt <= cap`, calling `on_remove` per key.
  fn evict_to(&mut self, cap: usize, mut on_remove: impl FnMut(&K)) {
    while self.entry_cnt > cap {
      let tail = self.tail;
      if let Some(node) = self.take_slot(tail) {
        on_remove(&node.key);
      } else {
        break;
      }
    }
  }

  /// Drops every entry whose expiry reading passed and invokes `on_remove` per key.
  fn evict_expired(&mut self, now_ns: u64, mut on_remove: impl FnMut(&K)) -> usize {
    if now_ns < self.min_expire_ns {
      return 0;
    }
    let mut idx = 0usize;
    let mut cnt = 0usize;
    let mut min_expire_ns = u64::MAX;
    while idx < self.node_li.len() {
      let expire_ns = self.node_li[idx].as_ref().map(|node| node.expire_ns);
      match expire_ns {
        Some(expire_ns) if expire_ns <= now_ns => {
          if let Some(node) = self.take_slot(idx) {
            on_remove(&node.key);
            cnt += 1;
          }
        }
        Some(expire_ns) => min_expire_ns = min_expire_ns.min(expire_ns),
        None => {}
      }
      idx += 1;
    }
    self.min_expire_ns = min_expire_ns;
    cnt
  }

  fn clear(&mut self) {
    self.node_li.clear();
    self.vacant_li.clear();
    self.head = NIL;
    self.tail = NIL;
    self.entry_cnt = 0;
    self.min_expire_ns = u64::MAX;
  }
}

/// Generic O(1) bounded TTL-LRU map shared by [`crate::DnsClient`].
pub(crate) struct TtlLruMap<K, V> {
  lru: SlotLru<K, V>,
  key_map: HashMap<K, usize>,
}

impl<K: Eq + Hash + Clone, V> TtlLruMap<K, V> {
  pub(crate) fn new(max_entry: usize) -> Self {
    Self {
      lru: SlotLru::new(max_entry),
      key_map: HashMap::new(),
    }
  }

  pub(crate) fn set_max_entry(&mut self, max_entry: usize) {
    self.lru.max_entry = max_entry;
    self.lru.evict_to(max_entry, |key| {
      self.key_map.remove(key);
    });
  }

  pub(crate) fn clear(&mut self) {
    self.lru.clear();
    self.key_map.clear();
  }

  pub(crate) fn get(&mut self, key: &K, now_ns: u64) -> Option<&V> {
    let &idx = self.key_map.get(key)?;
    if self.lru.is_expired(idx, now_ns) {
      if let Some(node) = self.lru.take_slot(idx) {
        self.key_map.remove(&node.key);
      }
      return None;
    }
    self.lru.touch_get(idx)
  }

  pub(crate) fn insert(&mut self, key: K, val: V, ttl_sec: u32, now_ns: u64) {
    if self.lru.max_entry == 0 || ttl_sec == 0 {
      return;
    }
    let expire_ns = expiry_ns(now_ns, ttl_sec);
    if let Some(&existing) = self.key_map.get(&key) {
      self.lru.update_slot(existing, val, expire_ns);
      return;
    }
    self.lru.evict_to(self.lru.max_entry - 1, |evicted| {
      self.key_map.remove(evicted);
    });
    let idx = self.lru.alloc_slot(key.clone(), val, expire_ns);
    self.key_map.insert(key, idx);
  }
}

/// Removes one record-type slot for `key` from `key_map`, dropping the host when empty.
fn detach_host_slot(key_map: &mut HashMap<Rc<str>, [usize; QTYPE_CNT]>, key: &QueryKey) {
  let host = key.host();
  let qidx = qtype_idx(key.qtype());
  if let Some(slot) = key_map.get_mut(host) {
    slot[qidx] = NIL;
    if slot.iter().all(|&slot_idx| slot_idx == NIL) {
      key_map.remove(host);
    }
  }
}

/// Mutable state of [`DnsCache`].
struct CacheInner {
  /// O(1) slot LRU table.
  lru: SlotLru<QueryKey, Answer>,
  /// Host name to the slot of each record type, [`NIL`] when absent.
  key_map: HashMap<Rc<str>, [usize; QTYPE_CNT]>,
}

impl CacheInner {
  /// Creates an empty slot table.
  fn new(max_entry: usize) -> Self {
    Self {
      lru: SlotLru::new(max_entry),
      key_map: HashMap::new(),
    }
  }

  /// Removes slot `idx` from the table.
  fn remove_slot(&mut self, idx: usize) {
    let Some(node) = self.lru.take_slot(idx) else {
      return;
    };
    detach_host_slot(&mut self.key_map, &node.key);
  }

  /// Looks `(host, qtype)` up and shares the stored answer.
  #[inline]
  fn get_rc_str<C: Clock>(&mut self, host: &str, qtype: AddrQType, clock: &C) -> Option<Answer> {
    self.get_rc_str_ttl(host, qtype, clock).map(|(ans, _)| ans)
  }

  /// Looks `(host, qtype)` up and returns both the shared answer and remaining TTL in seconds.
  #[inline]
  fn get_rc_str_ttl<C: Clock>(
    &mut self,
    host: &str,
    qtype: AddrQType,
    clock: &C,
  ) -> Option<(Answer, u32)> {
    let idx = self.key_map.get(host)?[qtype_idx(qtype)];
    if idx == NIL {
      return None;
    }
    // The key lookup comes first, so a miss never reads the clock at all.
    let now_ns = clock.now_ns();
    if self.lru.is_expired(idx, now_ns) {
      self.remove_slot(idx);
      return None;
    }
    let expire_ns = self.lru.node(idx)?.expire_ns;
    let rem_sec = u32::try_from(expire_ns.saturating_sub(now_ns) / NS_PER_SEC)
      .unwrap_or(MAX_CACHE_TTL_SEC)
      .min(MAX_CACHE_TTL_SEC);
    let ans = self.lru.touch_get(idx).cloned()?;
    Some((ans, rem_sec))
  }

  /// Inserts or refreshes `key` and evicts the least recently used entries.
  fn insert(&mut self, key: QueryKey, answer: Answer, expire_ns: u64) {
    if self.lru.max_entry == 0 {
      return;
    }
    let qidx = qtype_idx(key.qtype());
    let existing = self.key_map.get(key.host()).map_or(NIL, |slot| slot[qidx]);
    if existing != NIL {
      self.lru.update_slot(existing, answer, expire_ns);
      return;
    }
    self.lru.evict_to(self.lru.max_entry - 1, |evicted| {
      detach_host_slot(&mut self.key_map, evicted);
    });
    let host = Rc::clone(&key.host);
    let idx = self.lru.alloc_slot(key, answer, expire_ns);
    self.key_map.entry(host).or_insert([NIL; QTYPE_CNT])[qidx] = idx;
  }

  /// Drops every entry whose expiry reading passed.
  fn evict_expired(&mut self, now_ns: u64) -> usize {
    self
      .lru
      .evict_expired(now_ns, |key| detach_host_slot(&mut self.key_map, key))
  }
}

/// Transport leg a coalesced lookup runs over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Leg {
  /// Datagram path.
  Udp,
  /// Stream retry taken after a truncated datagram.
  #[cfg(feature = "tcp")]
  Tcp,
}

/// Identity of one in-flight lookup.
///
/// The answer cache is keyed by [`QueryKey`] alone, but an in-flight query is
/// also bound to its transport: a stream retry must never wait on a datagram
/// leader that is about to report the same truncation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct InflightKey {
  /// Answer key of the lookup.
  key: QueryKey,
  /// Transport leg of the lookup.
  leg: Leg,
}

/// Bounded TTL cache with in-flight coalescing.
pub struct DnsCache<C: Clock + 'static = SystemClock> {
  /// LRU and TTL state.
  inner: RefCell<CacheInner>,
  /// In-flight lookups keyed by answer key and transport leg.
  inflight: Singleflight<InflightKey, Rc<AddrList>>,
  /// Clock shared with the resolver that inserts entries.
  clock: Rc<C>,
  /// Registration owning the cache's 1 Hz hook.
  reclaim: ReclaimSlot,
}

impl DnsCache<SystemClock> {
  /// Creates a cache of at most `max_entry` answers on the system clock.
  pub fn new(max_entry: usize) -> Rc<Self> {
    Self::with_clock(max_entry, Rc::new(SystemClock::new()))
  }
}

impl<C: Clock + 'static> DnsCache<C> {
  /// Creates a cache that reads `clock` for TTL bookkeeping.
  pub fn with_clock(max_entry: usize, clock: Rc<C>) -> Rc<Self> {
    let cache = Rc::new(Self {
      inner: RefCell::new(CacheInner::new(max_entry)),
      inflight: Singleflight::new(),
      clock,
      reclaim: ReclaimSlot::new(),
    });
    cache.enable_reclaim();
    cache
  }

  /// Registers the 1 Hz eviction hook when a core context is entered.
  ///
  /// The call is idempotent, so a resolver can repeat it on every lookup
  /// without paying more than one `Option` read.
  pub fn enable_reclaim(self: &Rc<Self>) {
    if self.reclaim.is_armed() {
      return;
    }
    let hook: Rc<dyn ReclaimHook> = Rc::new(WeakReclaim::new(self));
    let _ = self.reclaim.arm(hook);
  }

  /// Current clock reading used for TTL bookkeeping.
  #[inline]
  pub fn now_ns(&self) -> u64 {
    self.clock.now_ns()
  }

  /// Number of live entries.
  #[inline]
  pub fn len(&self) -> usize {
    self.inner.borrow().lru.entry_cnt
  }

  /// Whether the cache holds no live entry.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Stores `addr_li` under `key` for `ttl` seconds from the current reading.
  pub fn insert(&self, key: QueryKey, addr_li: AddrList, ttl: u32) {
    self.insert_answer(key, Answer::Addr(Rc::new(addr_li)), ttl);
  }

  /// Stores any answer, positive or negative, for `ttl` seconds (capped at [`MAX_CACHE_TTL_SEC`]).
  pub(crate) fn insert_answer(&self, key: QueryKey, answer: Answer, ttl: u32) {
    let expire_ns = expiry_ns(self.now_ns(), ttl);
    self.inner.borrow_mut().insert(key, answer, expire_ns);
  }

  /// Reads a normalized host name and shares the answer with the cache.
  ///
  /// The hot resolver path never copies the list itself: the cache and the
  /// caller hold the same `Rc`, and only a caller that needs an owned
  /// [`AddrList`] clones it.
  pub(crate) fn get_rc_str(&self, host: &str, qtype: AddrQType) -> Option<Answer> {
    self
      .inner
      .borrow_mut()
      .get_rc_str(host, qtype, &*self.clock)
  }

  /// Reads a normalized host name together with its remaining TTL in seconds.
  pub(crate) fn get_with_rem_ttl_sec(&self, host: &str, qtype: AddrQType) -> Option<(Answer, u32)> {
    self
      .inner
      .borrow_mut()
      .get_rc_str_ttl(host, qtype, &*self.clock)
  }

  /// Reads `key`, refreshing its LRU position.
  ///
  /// A hit returns the stored list behind the cache's own `Rc`, so a caller
  /// that only inspects the answer pays no copy.
  pub fn get(&self, key: &QueryKey) -> Option<Rc<AddrList>> {
    match self
      .inner
      .borrow_mut()
      .get_rc_str(key.host(), key.qtype(), &*self.clock)?
    {
      Answer::Addr(addr_li) => Some(addr_li),
      Answer::Negative(_) => None,
    }
  }

  /// Drops every expired entry and reports how many left.
  pub fn evict_expired(&self) -> usize {
    let now_ns = self.now_ns();
    self.inner.borrow_mut().evict_expired(now_ns)
  }

  /// Runs one coalesced lookup keyed by `(key, leg)`.
  ///
  /// `cached` settles a cached answer, positive or negative, and `lead` runs
  /// the network query and stores its answer. Waiters share one `Rc`; a
  /// cancelled leader abandons its slot so a waiter retries the lookup.
  pub(crate) async fn coalesce<FCached, F, Fut>(
    &self,
    key: &QueryKey,
    leg: Leg,
    mut cached: FCached,
    mut lead: F,
  ) -> Result<Rc<AddrList>>
  where
    FCached: FnMut(&QueryKey) -> Option<Result<Rc<AddrList>>>,
    F: FnMut(&QueryKey) -> Fut,
    Fut: Future<Output = Result<Rc<AddrList>>>,
  {
    let inflight_key = InflightKey {
      key: key.clone(),
      leg,
    };
    self
      .inflight
      .coalesce(inflight_key, |ik| cached(&ik.key), |ik| lead(&ik.key))
      .await
  }
}

/// Evicts expired answers on the executor reclaim tick.
///
/// [`WeakReclaim`] keeps the registry from owning the cache, so the `Rc` held
/// by a resolver stays the only strong reference and a tick that finds the cache
/// gone is a no-op.
impl<C: Clock + 'static> ReclaimHook for DnsCache<C> {
  fn on_reclaim(&self, _now_ns: u64) {
    self.evict_expired();
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    !self.is_empty()
  }
}
