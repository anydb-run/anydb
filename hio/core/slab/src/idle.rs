//! Backend-generic batch watch state machine for the idle connection watch.
//!
//! A parked connection leaves the main loop's slab entirely and lives in this
//! generation-checked, page-reclaimable table beside its caller metadata `T`.
//! The private poller descriptor belongs to the backend through
//! [`IdlePoll`](hio_trait::IdlePoll); everything that decides when to park,
//! re-arm, drain and reclaim is shared here.
//!
//! The state machine lives beside [`PagedGenSlab`] instead of the protocol crate
//! so a backend can name it as its [`IdlePollDriver`](hio_trait::IdlePollDriver)
//! set without depending on the protocol layer above it.

use hio_trait::{
  Domain, ErrorKind, IDLE_DRAIN_CAP, IdleEvent, IdleKey, IdleParkResult, IdlePoll, IoError,
  IoResult,
};

use crate::{PagedGenSlab, SlabKey};

/// Maps the opaque contract key back to its generation-checked slab slot.
#[inline]
const fn slot(key: IdleKey) -> SlabKey {
  SlabKey::decode(key.to_u64())
}

/// Parked socket address family is IPv6 (`Domain::V6`); clear implies `Domain::V4`.
const BIT_V6: u8 = 1 << 0;
/// One-shot readiness has fired and is not currently armed in the kernel poller.
const BIT_FIRED: u8 = 1 << 1;
/// Deferred `rearm` sits in the poller's queue awaiting the next drain.
const BIT_REARM_QUEUED: u8 = 1 << 2;

/// One parked socket detached from the main loop plus inline caller metadata.
struct Parked<D: IdlePoll, T> {
  /// Detached handle, or the loop handle a backend keeps alive across a park so
  /// its readiness state is reused on the next unpark.
  sock: D::Parked,
  /// Compact bitflags (`BIT_V6`, `BIT_FIRED`, `BIT_REARM_QUEUED`).
  meta: u8,
  /// Caller-supplied per-connection state stored inline without a lookup.
  user: T,
}

impl<D: IdlePoll, T> Parked<D, T> {
  /// Extracts the stored [`Domain`] without issuing a `getsockname` syscall.
  #[inline]
  fn domain(&self) -> Domain {
    if (self.meta & BIT_V6) != 0 {
      Domain::V6
    } else {
      Domain::V4
    }
  }
}

/// Batch watch set pairing a backend poller with a reclaimable slot table.
pub struct PollIdleSet<D: IdlePoll, T> {
  /// Parked sockets indexed by generation-checked slot keys.
  ///
  /// Declared before `poll` so every parked descriptor closes before the
  /// poller descriptor itself closes.
  slot_slab: PagedGenSlab<Parked<D, T>>,
  /// Nested poller descriptor adopted as a driver socket so `tcp_readable`
  /// awaits it.
  poll: D::Sock,
  /// Backend-specific poller state.
  state: D::PollState,
}

impl<D: IdlePoll, T> PollIdleSet<D, T> {
  /// Creates a batch set around a freshly built private poller.
  ///
  /// # Errors
  ///
  /// Reports a failed poller creation.
  pub fn new(driver: &D) -> IoResult<Self> {
    let (poll, state) = driver.idle_poll_new()?;
    Ok(Self {
      slot_slab: PagedGenSlab::new(),
      poll,
      state,
    })
  }

  /// Number of live parked connections.
  #[inline]
  pub fn len(&self) -> usize {
    self.slot_slab.len()
  }

  /// Whether no connections are currently parked.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Backing slab page count currently allocated.
  #[inline]
  pub fn page_cnt(&self) -> usize {
    self.slot_slab.page_cnt()
  }

  /// Whether at least one empty slab page exceeds the steady-state headroom budget.
  #[inline]
  pub fn has_reclaimable(&self) -> bool {
    self.slot_slab.has_reclaimable()
  }

  /// Borrows caller metadata for `key`.
  #[inline]
  pub fn get(&self, key: IdleKey) -> Option<&T> {
    self.slot_slab.get(slot(key)).map(|entry| &entry.user)
  }

  /// Mutably borrows caller metadata for `key`.
  #[inline]
  pub fn get_mut(&mut self, key: IdleKey) -> Option<&mut T> {
    self
      .slot_slab
      .get_mut(slot(key))
      .map(|entry| &mut entry.user)
  }

  /// Parks `sock` with caller `user` data, rolling back with zero allocations on
  /// failure.
  pub fn park(&mut self, driver: &D, sock: D::Sock, user: T) -> IdleParkResult<(D::Sock, T)> {
    let domain = driver.idle_sock_domain(&sock);
    let meta = match domain {
      Domain::V6 => BIT_V6,
      Domain::V4 => 0,
    };
    let Self {
      slot_slab,
      poll,
      state,
    } = self;
    match slot_slab.try_insert_with(|key| {
      if let Err(err) = driver.idle_watch(poll, state, &sock, key.encode()) {
        return Err(((sock, user), err));
      }
      match driver.idle_detach(sock) {
        Ok(parked) => Ok(Parked {
          sock: parked,
          meta,
          user,
        }),
        Err((sock, err)) => {
          driver.idle_unwatch_sock(poll, state, &sock);
          Err(((sock, user), err))
        }
      }
    }) {
      Ok(key) => Ok(IdleKey::from_u64(key.encode())),
      Err(pair) => Err(pair),
    }
  }

  /// Parks `sock` with `user` metadata, awaiting cancelled in-flight completion if detach initially
  /// reports [`ErrorKind::WouldBlock`].
  ///
  /// Returns `None` as the error payload if [`IdlePoll::idle_attach`] fails
  /// after [`IdlePoll::idle_settle_detach`] has already consumed the descriptor.
  pub async fn park_settled(
    &mut self,
    driver: &D,
    sock: D::Sock,
    user: T,
  ) -> IdleParkResult<Option<(D::Sock, T)>> {
    let domain = driver.idle_sock_domain(&sock);
    let (sock, user) = match self.park(driver, sock, user) {
      Ok(key) => return Ok(key),
      Err((pair, err)) if err.kind() == ErrorKind::WouldBlock => pair,
      Err((pair, err)) => return Err((Some(pair), err)),
    };
    let parked = match driver.idle_settle_detach(sock).await {
      Ok(parked) => parked,
      Err((sock, err)) => return Err((Some((sock, user)), err)),
    };
    let sock = match driver.idle_attach(parked, domain) {
      Ok(sock) => sock,
      Err(err) => return Err((None, err)),
    };
    self
      .park(driver, sock, user)
      .map_err(|(pair, err)| (Some(pair), err))
  }

  /// Non-blocking receive directly on a parked handle.
  #[inline]
  pub fn try_recv(&mut self, driver: &D, key: IdleKey, buf: &mut [u8]) -> IoResult<usize> {
    let Some(entry) = self.slot_slab.get_mut(slot(key)) else {
      return Err(IoError::closed());
    };
    driver.idle_recv(&mut entry.sock, buf)
  }

  /// Non-blocking send directly on a parked handle.
  #[inline]
  pub fn try_send(&mut self, driver: &D, key: IdleKey, buf: &[u8]) -> IoResult<usize> {
    let Some(entry) = self.slot_slab.get_mut(slot(key)) else {
      return Err(IoError::closed());
    };
    driver.idle_send(&entry.sock, buf)
  }

  /// Re-arms one-shot readiness on `key` in place without unparking.
  pub fn rearm(&mut self, driver: &D, key: IdleKey) -> IoResult<()> {
    let Self {
      slot_slab,
      poll,
      state,
    } = self;
    let Some(entry) = slot_slab.get_mut(slot(key)) else {
      return Err(IoError::closed());
    };
    if (entry.meta & BIT_REARM_QUEUED) != 0 {
      return Ok(());
    }
    entry.meta &= !BIT_FIRED;
    if driver.idle_rewatch(poll, state, &entry.sock, key.to_u64())? {
      entry.meta |= BIT_REARM_QUEUED;
    } else {
      entry.meta &= !BIT_REARM_QUEUED;
    }
    Ok(())
  }

  /// Re-arms one-shot readiness on all `key_li` entries, processing every entry
  /// and returning the first error encountered.
  pub fn rearm_batch(&mut self, driver: &D, key_li: &[IdleKey]) -> IoResult<()> {
    let mut first_err: Option<IoError> = None;
    for chunk in key_li.chunks(IDLE_DRAIN_CAP) {
      let mut valid_li = [const { SlabKey::decode(0) }; IDLE_DRAIN_CAP];
      let mut valid_cnt = 0usize;
      for &key in chunk {
        let sk = slot(key);
        let Some(entry) = self.slot_slab.get(sk) else {
          if first_err.is_none() {
            first_err = Some(IoError::closed());
          }
          continue;
        };
        if (entry.meta & BIT_REARM_QUEUED) != 0 || valid_li[..valid_cnt].contains(&sk) {
          continue;
        }
        valid_li[valid_cnt] = sk;
        valid_cnt += 1;
      }
      if valid_cnt == 0 {
        continue;
      }
      let Self {
        slot_slab,
        poll,
        state,
      } = self;
      let mut queued = [false; IDLE_DRAIN_CAP];
      let res = {
        if let Some(first) = slot_slab.get(valid_li[0]) {
          let mut item_li = [(&first.sock, valid_li[0].encode()); IDLE_DRAIN_CAP];
          let mut item_cnt = 1usize;
          for &sk in &valid_li[1..valid_cnt] {
            if let Some(entry) = slot_slab.get(sk) {
              item_li[item_cnt] = (&entry.sock, sk.encode());
              item_cnt += 1;
            }
          }
          driver.idle_rewatch_batch(poll, state, &item_li[..item_cnt], &mut queued[..item_cnt])
        } else {
          Ok(())
        }
      };
      let batch_ok = match res {
        Ok(()) => true,
        Err(err) => {
          if first_err.is_none() {
            first_err = Some(err);
          }
          false
        }
      };
      for i in 0..valid_cnt {
        if let Some(entry) = slot_slab.get_mut(valid_li[i])
          && (batch_ok || queued[i])
        {
          entry.meta &= !BIT_FIRED;
          if queued[i] {
            entry.meta |= BIT_REARM_QUEUED;
          } else {
            entry.meta &= !BIT_REARM_QUEUED;
          }
        }
      }
    }
    if let Some(err) = first_err {
      Err(err)
    } else {
      Ok(())
    }
  }
  /// Removes a parked socket from the poll set, cancels any queued re-arm, and
  /// re-attaches it.
  pub fn unpark(&mut self, driver: &D, key: IdleKey) -> IoResult<(D::Sock, T)> {
    let Self {
      slot_slab,
      poll,
      state,
    } = self;
    driver.idle_check_poll(poll)?;
    let Some(parked) = slot_slab.remove(slot(key)) else {
      return Err(IoError::closed());
    };
    let domain = parked.domain();
    if (parked.meta & BIT_REARM_QUEUED) != 0 {
      if !driver.idle_cancel_queued(state, &parked.sock) {
        driver.idle_unwatch(poll, state, &parked.sock);
      }
    } else if !(D::AUTO_DEL_ON_FIRE && (parked.meta & BIT_FIRED) != 0) {
      driver.idle_unwatch(poll, state, &parked.sock);
    }
    let sock = driver.idle_attach(parked.sock, domain)?;
    Ok((sock, parked.user))
  }

  /// Removes `key` from the set and drops its unique handle directly.
  pub fn close(&mut self, driver: &D, key: IdleKey) -> Option<T> {
    let parked = self.slot_slab.remove(slot(key))?;
    if (parked.meta & BIT_REARM_QUEUED) != 0 {
      let _ = driver.idle_cancel_queued(&mut self.state, &parked.sock);
    }
    Some(parked.user)
  }

  /// Closes all live entries in `key_li`, passing each metadata item to `on_meta`,
  /// and returns the number of live entries removed.
  pub fn close_batch_with(
    &mut self,
    driver: &D,
    key_li: &[IdleKey],
    mut on_meta: impl FnMut(T),
  ) -> usize {
    let mut closed = 0usize;
    for chunk in key_li.chunks(IDLE_DRAIN_CAP) {
      let mut removed: [Option<Parked<D, T>>; IDLE_DRAIN_CAP] = [const { None }; IDLE_DRAIN_CAP];
      let mut cnt = 0usize;
      for &key in chunk {
        if let Some(entry) = self.slot_slab.remove(slot(key)) {
          removed[cnt] = Some(entry);
          cnt += 1;
        }
      }
      if cnt == 0 {
        continue;
      }
      if let Some(first_queued) = removed[..cnt]
        .iter()
        .flatten()
        .find(|entry| (entry.meta & BIT_REARM_QUEUED) != 0)
      {
        let mut cancel_refs = [&first_queued.sock; IDLE_DRAIN_CAP];
        let mut cancel_cnt = 0usize;
        for entry in removed[..cnt].iter().flatten() {
          if (entry.meta & BIT_REARM_QUEUED) != 0 {
            cancel_refs[cancel_cnt] = &entry.sock;
            cancel_cnt += 1;
          }
        }
        driver.idle_cancel_queued_batch(&mut self.state, &cancel_refs[..cancel_cnt]);
      }
      for slot in &mut removed[..cnt] {
        if let Some(entry) = slot.take() {
          drop(entry.sock);
          on_meta(entry.user);
          closed += 1;
        }
      }
    }
    closed
  }

  /// Reclaims completely empty slab pages and trims idle poller buffers.
  pub fn reclaim(&mut self, driver: &D) -> usize {
    driver.idle_release(&mut self.state);
    self.slot_slab.reclaim_idle(driver.idle_now_ns())
  }

  /// Waits until at least one parked connection is ready.
  ///
  /// # Errors
  ///
  /// Reports a backend wait or drain failure.
  pub async fn wait(&mut self, driver: &D, out: &mut [IdleEvent]) -> IoResult<usize> {
    if out.is_empty() {
      return Ok(0);
    }
    loop {
      let cnt = self.drain_live(driver, out)?;
      if cnt > 0 {
        return Ok(cnt);
      }
      // Only re-drain when a cached edge bit was actually dropped (e.g. epoll or
      // kqueue on this host), skipping the redundant syscall when the clear is a
      // no-op (io_uring).
      if driver.idle_clear_read_ready(&self.poll) {
        let cnt = self.drain_live(driver, out)?;
        if cnt > 0 {
          return Ok(cnt);
        }
      }
      driver.tcp_readable(&self.poll).await?;
    }
  }

  /// Drains live ready events directly into `out`, returning the number written.
  fn drain_live(&mut self, driver: &D, out: &mut [IdleEvent]) -> IoResult<usize> {
    let Self {
      slot_slab,
      poll,
      state,
    } = self;
    let mut emitted = 0usize;
    while emitted < out.len() {
      let want = (out.len() - emitted).min(IDLE_DRAIN_CAP);
      let raw_cnt = driver.idle_drain(poll, state, want, |raw_key, hup| {
        let key = IdleKey::from_u64(raw_key);
        if let Some(entry) = slot_slab.get_mut(slot(key)) {
          entry.meta = (entry.meta | BIT_FIRED) & !BIT_REARM_QUEUED;
          out[emitted] = IdleEvent { key, hup };
          emitted += 1;
        }
      })?;
      if raw_cnt < want {
        break;
      }
    }
    Ok(emitted)
  }
}

/// Implements [`IdlePollDriver`](hio_trait::IdlePollDriver) for a backend that
/// implements [`IdlePoll`](hio_trait::IdlePoll).
///
/// The impl must be written in the backend crate: a blanket impl would be
/// rejected by the orphan rule because both the trait and the driver type are
/// foreign there. Expanding the delegation here keeps the implementation in one
/// place.
#[macro_export]
macro_rules! impl_idle_poll_driver {
  ($driver:ty) => {
    impl $crate::__trait::IdlePollDriver for $driver {
      type IdleSet<T> = $crate::PollIdleSet<Self, T>;

      #[inline]
      fn idle_set_new<T>(&self) -> $crate::__trait::IoResult<Self::IdleSet<T>> {
        $crate::PollIdleSet::new(self)
      }

      #[inline]
      fn idle_len<T>(set: &Self::IdleSet<T>) -> usize {
        set.len()
      }

      #[inline]
      fn idle_page_cnt<T>(set: &Self::IdleSet<T>) -> usize {
        set.page_cnt()
      }

      #[inline]
      fn idle_park<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        sock: Self::Sock,
        meta: T,
      ) -> $crate::__trait::IdleParkResult<(Self::Sock, T)> {
        set.park(self, sock, meta)
      }

      async fn idle_park_settled<'a, T>(
        &'a self,
        set: &'a mut Self::IdleSet<T>,
        sock: Self::Sock,
        meta: T,
      ) -> $crate::__trait::IdleParkResult<Option<(Self::Sock, T)>> {
        set.park_settled(self, sock, meta).await
      }

      #[inline]
      fn idle_get<T>(set: &Self::IdleSet<T>, key: $crate::__trait::IdleKey) -> Option<&T> {
        set.get(key)
      }

      #[inline]
      fn idle_get_mut<T>(
        set: &mut Self::IdleSet<T>,
        key: $crate::__trait::IdleKey,
      ) -> Option<&mut T> {
        set.get_mut(key)
      }

      #[inline]
      fn idle_try_recv<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key: $crate::__trait::IdleKey,
        buf: &mut [u8],
      ) -> $crate::__trait::IoResult<usize> {
        set.try_recv(self, key, buf)
      }

      #[inline]
      fn idle_try_send<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key: $crate::__trait::IdleKey,
        buf: &[u8],
      ) -> $crate::__trait::IoResult<usize> {
        set.try_send(self, key, buf)
      }

      #[inline]
      fn idle_rearm<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key: $crate::__trait::IdleKey,
      ) -> $crate::__trait::IoResult<()> {
        set.rearm(self, key)
      }

      #[inline]
      fn idle_unpark<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key: $crate::__trait::IdleKey,
      ) -> $crate::__trait::IoResult<(Self::Sock, T)> {
        set.unpark(self, key)
      }

      #[inline]
      fn idle_close<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key: $crate::__trait::IdleKey,
      ) -> Option<T> {
        set.close(self, key)
      }

      #[inline]
      fn idle_reclaim<T>(&self, set: &mut Self::IdleSet<T>) -> usize {
        set.reclaim(self)
      }

      #[inline]
      fn idle_has_reclaim<T>(set: &Self::IdleSet<T>) -> bool {
        set.has_reclaimable()
      }

      #[inline]
      fn idle_rearm_batch<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key_li: &[$crate::__trait::IdleKey],
      ) -> $crate::__trait::IoResult<()> {
        set.rearm_batch(self, key_li)
      }

      #[inline]
      fn idle_close_batch<T>(
        &self,
        set: &mut Self::IdleSet<T>,
        key_li: &[$crate::__trait::IdleKey],
        on_meta: impl FnMut(T),
      ) -> usize {
        set.close_batch_with(self, key_li, on_meta)
      }

      async fn idle_wait<'a, T>(
        &'a self,
        set: &'a mut Self::IdleSet<T>,
        out: &'a mut [$crate::__trait::IdleEvent],
      ) -> $crate::__trait::IoResult<usize> {
        set.wait(self, out).await
      }
    }
  };
}
