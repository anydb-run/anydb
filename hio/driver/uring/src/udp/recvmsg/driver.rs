//! Driver-side wiring for multishot `recvmsg`: slot lifecycle, completion
//! application and the awaitable managed receive entry.

use super::*;

impl DriverInner {
  /// Stores a multishot `recvmsg` entry for one socket and queues its arm.
  pub(crate) fn open_multi_recvmsg(
    &mut self,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    pbuf: Rc<PbufRing>,
  ) -> ReadyKey {
    let slot = fd.slot();
    let key = open_entry(
      &mut self.recvmsg_slab,
      &mut self.recvmsg_need_arm_li,
      MultiRecvMsg {
        state: MultiShotState::new(fd, fixed_idx),
        pbuf,
        // SAFETY: `msghdr` is a plain C structure that is valid when zeroed,
        // and the pump restates every field the kernel reads before it arms the
        // entry.
        msg: Box::new(unsafe { zeroed() }),
        ready_li: VecDeque::new(),
      },
    );
    self.set_fd_multi(slot, recvmsg_udata(key));
    key
  }

  /// Removes every `recvmsg` entry of `slot`, cancels its kernel operation and
  /// hands back its parked wakers so the caller wakes them outside this borrow.
  pub(crate) fn drop_multi_recvmsg(&mut self, slot: u32) -> Vec<Waker> {
    drop_entry(
      &mut self.recvmsg_slab,
      &mut self.fd_slab,
      &mut self.cancel_li,
      slot,
      recvmsg_key_of,
      recvmsg_udata,
    )
  }

  /// Arms every multishot `recvmsg` entry the dirty queue still names.
  ///
  /// `waker_li` receives the parked callers of entries the loop retired, since
  /// those entries will never arm and their callers have to fall back.
  pub(crate) fn pump_multi_recvmsg(&mut self, waker_li: &mut Vec<Waker>) -> IoResult<()> {
    // A loop whose kernel rejected the multishot form never arms another entry.
    // A pending arm would submit a form the kernel already refused, and the
    // datagram it consumed would be discarded instead of reaching the
    // single-shot fallback, so retire those entries and keep their callers
    // registered: each one reads `Unsupported` and the last one prunes. An
    // armed entry is left untouched for its own completion to retire.
    if self.recvmsg_multi_off {
      for key in take(&mut self.recvmsg_need_arm_li) {
        if let Some(entry) = self.recvmsg_slab.get_mut(key) {
          entry.retire();
          entry.parked_waker().wake_all(waker_li);
        }
      }
      return Ok(());
    }
    self.flush_pbuf_tail();
    pump_entry_li(
      &mut self.recvmsg_slab,
      &mut self.recvmsg_need_arm_li,
      &mut self.ring,
    )
  }
}

/// What one caller of [`UdpRecvmsgWait`] observed.
pub(crate) enum RecvmsgOutcome {
  /// One datagram with its source metadata and pooled payload.
  Datagram(RecvmsgItem),
  /// The entry retired or the loop already retired the form, so this call is
  /// served through the single-shot receive.
  ///
  /// A loop-wide rejection is recorded by the completion itself, so the outcome
  /// only tells this caller to fall back.
  Unsupported,
  /// Another pool already owns the socket's entry.
  Busy,
  /// The socket closed while the caller was parked.
  Closed,
  /// A failure that belongs to this socket only.
  Err(IoError),
}

/// Future that yields the next datagram of one socket's multishot entry.
///
/// The first poll joins (or opens) the entry, every later poll either takes a
/// queued datagram or parks on the entry. Dropping this future leaves the armed
/// entry alive, so a datagram the kernel already selected still reaches the next
/// caller instead of being lost.
type UdpRecvmsgWait<'a> = MultiShotWait<'a, RecvmsgPump>;

/// Datagram-receive protocol the shared multishot skeleton drives.
pub(crate) struct RecvmsgPump;

impl MultiShotPump for RecvmsgPump {
  type Entry = MultiRecvMsg;
  type Outcome = RecvmsgOutcome;
  type Aux = Rc<PbufRing>;

  #[inline]
  fn form_off(inner: &DriverInner) -> bool {
    inner.recvmsg_multi_off
  }

  #[inline]
  fn off_outcome() -> Option<RecvmsgOutcome> {
    Some(RecvmsgOutcome::Unsupported)
  }

  #[inline]
  fn resolve(
    inner: &DriverInner,
    cached: u64,
    fd: &SharedFd,
    pbuf: &Rc<PbufRing>,
  ) -> Option<ReadyKey> {
    resolve_entry(
      &inner.recvmsg_slab,
      &inner.fd_slab,
      cached,
      recvmsg_key_of,
      fd,
      |entry| entry.entry_serves(fd) && Rc::ptr_eq(&entry.pbuf, pbuf),
    )
  }

  #[inline]
  fn entry_holds(inner: &DriverInner, fd: &SharedFd) -> bool {
    inner.fd_multi(fd.slot()) >= UDATA_RECVMSG_BASE
  }

  #[inline]
  fn open(
    inner: &mut DriverInner,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    pbuf: Rc<PbufRing>,
  ) -> Result<ReadyKey, Vec<Waker>> {
    Ok(inner.open_multi_recvmsg(fd, fixed_idx, pbuf))
  }

  #[inline]
  fn queue_arm(inner: &mut DriverInner, key: ReadyKey) {
    inner.recvmsg_need_arm_li.push(key);
  }

  #[inline]
  fn entry_mut(inner: &mut DriverInner, key: ReadyKey) -> Option<&mut MultiRecvMsg> {
    inner.recvmsg_slab.get_mut(key)
  }

  #[inline]
  fn take(inner: &mut DriverInner, key: ReadyKey) -> Option<MultiRecvMsg> {
    inner.recvmsg_slab.remove(key)
  }

  #[inline]
  fn pack(key: ReadyKey) -> u64 {
    recvmsg_udata(key)
  }

  #[inline]
  fn arm_on_pop(entry: &MultiRecvMsg, off: bool) -> bool {
    // A retired form never arms again, so a datagram already queued is still
    // handed out while the entry stays disarmed.
    !off && entry.arm_wanted()
  }

  #[inline]
  fn empty(_entry: &mut MultiRecvMsg, off: bool) -> (bool, Option<RecvmsgOutcome>) {
    // Nothing queued and no arm can be requested, so this call falls back
    // instead of parking on a completion that cannot arrive.
    (false, off.then_some(RecvmsgOutcome::Unsupported))
  }

  #[inline]
  fn busy_outcome() -> RecvmsgOutcome {
    RecvmsgOutcome::Busy
  }

  #[inline]
  fn closed_outcome() -> RecvmsgOutcome {
    RecvmsgOutcome::Closed
  }

  fn unpark(driver: &Rc<RefCell<DriverInner>>, key: ReadyKey, token: u64) {
    release_parked(
      driver,
      key,
      token,
      |inner, key| {
        inner
          .recvmsg_slab
          .get_mut(key)
          .map(|entry| &mut entry.state.waker)
      },
      prune_finished::<RecvmsgPump>,
    );
  }

  #[inline]
  fn completion_key(user_data: u64) -> ReadyKey {
    recvmsg_key(user_data)
  }

  #[inline]
  fn cancel_key(key: ReadyKey) -> u64 {
    recvmsg_udata(key)
  }
}

/// Receives one datagram through the socket's multishot `recvmsg` entry.
///
/// Reports `None` when this call has to continue through the single-shot
/// managed receive: a pool without a provided buffer ring, a block too small for
/// the kernel header, a loop that already retired the form, a ring that ran dry,
/// or another pool owning the socket's entry.
pub(crate) async fn udp_recvmsg_managed(
  driver: &UringDriver,
  sock: &UringSock,
  pool: &UringBufPool,
) -> Option<IoResult<(UdpPktMeta, UringManagedBuf)>> {
  let (fd, fixed_idx) = match driver.sock_target_rc(sock) {
    Ok(target) => target,
    Err(err) => return Some(Err(err)),
  };
  let pbuf = pool.ensure_pbuf_ring()?;
  // A block that cannot carry the kernel header plus both reservations would
  // make the kernel reject every datagram of the entry. An incremental ring
  // keeps a selected block with the kernel and appends the next datagram behind
  // the previous one, while the completion parse reads one whole block from its
  // base, so such a pool stays on the single-shot managed receive.
  if !pbuf.is_active() || pbuf.is_incremental() || (pbuf.buf_len() as usize) < RECVMSG_HEAD_RESERVE
  {
    return None;
  }
  // Blocks returned since the last turn become visible before the entry arms.
  pbuf.flush_tail();
  match UdpRecvmsgWait::new(
    &driver.inner,
    fd,
    fixed_idx,
    Rc::clone(&pbuf),
    sock.multi_slot(),
  )
  .await
  {
    RecvmsgOutcome::Datagram(RecvmsgItem { meta, buf }) => Some(Ok((meta, buf))),
    // The entry retired, or the loop already retired the form; the completion
    // recorded a loop-wide rejection itself, so this call only falls back.
    RecvmsgOutcome::Unsupported => None,
    // Another pool already owns the socket's multishot entry.
    RecvmsgOutcome::Busy => None,
    RecvmsgOutcome::Closed => Some(Err(IoError::closed())),
    RecvmsgOutcome::Err(err) => Some(Err(err)),
  }
}
