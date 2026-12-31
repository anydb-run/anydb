//! Setup-tier negotiation and ring creation.

use super::{
  map::{dont_fork, map_anon_pair, map_file},
  *,
};

/// Microseconds in one millisecond.
const US_PER_MS: u32 = 1_000;

/// Setup flags of one capability tier.
///
/// The chain is ordered by [`SetupTier::fallback_li`]; a lower tier drops the
/// newest optional flags so an older kernel still finds a ring it can build.
pub(super) fn tier_flag(tier: SetupTier) -> u32 {
  match tier {
    // 6.6+: both optional memory flags.
    SetupTier::Auto | SetupTier::SingleIssuer => {
      IORING_SETUP_SINGLE_ISSUER
        | IORING_SETUP_DEFER_TASKRUN
        | IORING_SETUP_TASKRUN_FLAG
        | IORING_SETUP_NO_SQARRAY
        | IORING_SETUP_NO_MMAP
    }
    // 6.5 knows `NO_MMAP` but not `NO_SQARRAY`.
    SetupTier::Taskrun => {
      IORING_SETUP_SINGLE_ISSUER
        | IORING_SETUP_DEFER_TASKRUN
        | IORING_SETUP_TASKRUN_FLAG
        | IORING_SETUP_NO_MMAP
    }
    // 6.1-6.4: deferred task work without either memory flag.
    SetupTier::TaskrunNoSqarray => {
      IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_TASKRUN_FLAG
    }
    // Kernels without `DEFER_TASKRUN`: cooperative task work.
    SetupTier::Portable => IORING_SETUP_COOP_TASKRUN | IORING_SETUP_TASKRUN_FLAG,
  }
}

/// Setup flag and thread parameters of one poll mode.
///
/// `SQPOLL` leaves `IORING_SETUP_SQ_AFF` unset: the configuration carries no
/// separate polling core, and pinning the thread to the issuing executor core
/// would make the poller and the loop fight for the same CPU. A caller that
/// really wants a dedicated poller core gets it from the kernel policy, not
/// from an accidental affinity. `IOPOLL` needs no thread. The kernel field is
/// milliseconds although the configuration carries microseconds, so the idle
/// budget is rounded up. User-space busy polling and interrupt waits add no
/// kernel flag.
fn poll_setup(poll_mode: PollMode) -> (u32, u32, u32) {
  match poll_mode {
    PollMode::SqPoll { idle_us } => (IORING_SETUP_SQPOLL, 0, sq_idle_ms(idle_us)),
    PollMode::IoPoll => (IORING_SETUP_IOPOLL, 0, 0),
    PollMode::Interrupt | PollMode::BusyPoll { .. } => (0, 0, 0),
  }
}

/// Converts a microsecond idle budget to the kernel's millisecond field.
///
/// [`DriverCfg::validate`] already rejected a zero budget, so the rounding is
/// the only work left.
#[inline]
pub(super) fn sq_idle_ms(idle_us: u32) -> u32 {
  idle_us.div_ceil(US_PER_MS)
}

/// Whether another setup candidate may fix `err` for `flag`.
fn retry_setup(err: &IoError, flag: u32) -> bool {
  match err.raw_os_error() {
    Some(libc::EINVAL) => true,
    // Dropping the caller-provided memory tier is the only reason an
    // allocation failure can be fixed by another attempt.
    Some(libc::ENOMEM) => flag & IORING_SETUP_NO_MMAP != 0,
    _ => false,
  }
}

/// Negotiates setup flags for `cfg` through `try_one`.
///
/// Only [`SetupTier::Auto`] probes across capability tiers. An explicit setup
/// tier, `SQPOLL`, or `IOPOLL` request never falls back to a lower tier or
/// interrupt mode; kernel errors are returned directly.
pub(super) fn negotiate_setup<T>(
  cfg: &DriverCfg,
  mut try_one: impl FnMut(u32, u32, u32) -> IoResult<T>,
) -> IoResult<(T, SetupTier)> {
  let geometry = IORING_SETUP_CLAMP | IORING_SETUP_CQSIZE;
  let submit_all = if cfg.submit_all {
    IORING_SETUP_SUBMIT_ALL
  } else {
    0
  };
  let (poll_flag, sq_thread_cpu, sq_thread_idle) = poll_setup(cfg.poll_mode);
  let mut last_err = None;
  // The kernel rejects `SQPOLL` together with every taskrun flag, so an
  // `SQPOLL` ring uses minimal candidates. `IOPOLL` has no such conflict and
  // tries the tier chain when `SetupTier::Auto` is requested. Neither poll mode
  // falls back to interrupt mode on refusal.
  if poll_flag != 0 {
    if cfg.poll_mode == PollMode::IoPoll {
      if cfg.setup_tier == SetupTier::Auto {
        for &tier in SetupTier::Auto.fallback_li() {
          let flag = tier_flag(tier) | geometry | submit_all | poll_flag;
          match try_one(flag, 0, 0) {
            Ok(ring) => return Ok((ring, tier)),
            Err(err) => {
              if !retry_setup(&err, flag) {
                return Err(err);
              }
              last_err = Some(err);
            }
          }
        }
        for base in [IORING_SETUP_SINGLE_ISSUER, 0] {
          let flag = base | geometry | submit_all | poll_flag;
          match try_one(flag, 0, 0) {
            Ok(ring) => {
              let tier = if base == 0 {
                SetupTier::Portable
              } else {
                SetupTier::SingleIssuer
              };
              return Ok((ring, tier));
            }
            Err(err) => {
              if !retry_setup(&err, flag) {
                return Err(err);
              }
              last_err = Some(err);
            }
          }
        }
        return Err(
          last_err.unwrap_or_else(|| IoError::from(io::Error::from_raw_os_error(libc::EINVAL))),
        );
      }
      // Explicit setup tier with IOPOLL: never downgrade tier or poll mode.
      let flag = tier_flag(cfg.setup_tier) | geometry | submit_all | poll_flag;
      let ring = try_one(flag, 0, 0)?;
      return Ok((ring, cfg.setup_tier));
    }

    if cfg.setup_tier == SetupTier::Auto {
      for base in [IORING_SETUP_SINGLE_ISSUER, 0] {
        let flag = base | geometry | submit_all | poll_flag;
        match try_one(flag, sq_thread_cpu, sq_thread_idle) {
          Ok(ring) => {
            let tier = if base == 0 {
              SetupTier::Portable
            } else {
              SetupTier::SingleIssuer
            };
            return Ok((ring, tier));
          }
          Err(err) => {
            if !retry_setup(&err, flag) {
              return Err(err);
            }
            last_err = Some(err);
          }
        }
      }
      return Err(
        last_err.unwrap_or_else(|| IoError::from(io::Error::from_raw_os_error(libc::EINVAL))),
      );
    }
    // Explicit setup tier with SQPOLL: never downgrade tier or poll mode.
    let base = match cfg.setup_tier {
      SetupTier::SingleIssuer => IORING_SETUP_SINGLE_ISSUER,
      SetupTier::Portable => 0,
      tier => tier_flag(tier),
    };
    let flag = base | geometry | submit_all | poll_flag;
    let ring = try_one(flag, sq_thread_cpu, sq_thread_idle)?;
    return Ok((ring, cfg.setup_tier));
  }

  if cfg.setup_tier != SetupTier::Auto {
    // Explicit setup tier: return the kernel error directly instead of
    // silently degrading to a lower tier.
    let flag = tier_flag(cfg.setup_tier) | geometry | submit_all;
    let ring = try_one(flag, 0, 0)?;
    return Ok((ring, cfg.setup_tier));
  }

  for &tier in SetupTier::Auto.fallback_li() {
    let base = tier_flag(tier) | geometry | submit_all;
    match try_one(base, 0, 0) {
      Ok(ring) => return Ok((ring, tier)),
      Err(err) => {
        if !retry_setup(&err, base) {
          return Err(err);
        }
        last_err = Some(err);
      }
    }
  }
  // The plainest configurations are the last resort: cooperative task work
  // without a single issuer, then the bare setup call. Their error describes
  // how far this kernel gets.
  let coop = IORING_SETUP_COOP_TASKRUN | IORING_SETUP_TASKRUN_FLAG;
  let fallback_li = [
    IORING_SETUP_SINGLE_ISSUER | coop | geometry,
    coop | geometry,
    geometry,
  ];
  for flag in fallback_li {
    if flag == (coop | geometry) && !cfg.submit_all {
      // The portable tier already tried this exact cooperative flag set
      // without the optional submit-all hint.
      continue;
    }
    match try_one(flag, 0, 0) {
      Ok(ring) => return Ok((ring, SetupTier::Portable)),
      Err(err) => last_err = Some(err),
    }
  }
  Err(last_err.unwrap_or_else(|| IoError::from(io::Error::from_raw_os_error(libc::EINVAL))))
}

impl RawRing {
  /// Creates a ring from the configured setup tier and polling mode.
  ///
  /// Every tier of [`SetupTier::fallback_li`] is one flag set the kernel can
  /// actually accept: `COOP_TASKRUN` and `DEFER_TASKRUN` are mutually exclusive,
  /// so mixing them would make even a modern kernel reject the very first setup
  /// call. Kernel-version probing across tiers is kept only for
  /// [`SetupTier::Auto`]; an explicit setup tier, `SQPOLL`, or `IOPOLL` request
  /// fails fast with the kernel's [`IoError`] instead of silently downgrading.
  pub(crate) fn new(cfg: &DriverCfg) -> IoResult<Self> {
    // `DriverCfg::validate` rejected a zero capacity or multiplier before the
    // ring was created, so a capacity of one or more rounds up inside the
    // kernel's power-of-two bounds without a lower clamp.
    let sq_entry_cnt = cfg.sq_cap.min(KERN_MAX_ENTRY).next_power_of_two();
    let cq_entry_cnt = ((u64::from(sq_entry_cnt) * u64::from(cfg.cq_mult))
      .min(u64::from(KERN_MAX_CQ_ENTRY)) as u32)
      .next_power_of_two();
    let (mut ring, setup_tier) = negotiate_setup(cfg, |flag, sq_thread_cpu, sq_thread_idle| {
      Self::try_new(
        sq_entry_cnt,
        cq_entry_cnt,
        flag,
        sq_thread_cpu,
        sq_thread_idle,
      )
    })?;
    ring.setup_tier = setup_tier;
    Ok(ring)
  }

  /// Builds one ring with an exact flag set.
  fn try_new(
    sq_entry_cnt: u32,
    cq_entry_cnt: u32,
    flag: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
  ) -> IoResult<Self> {
    let no_mmap = flag & IORING_SETUP_NO_MMAP != 0;
    let req_no_sqarray = flag & IORING_SETUP_NO_SQARRAY != 0;
    let mut param = IoUringParam {
      flag,
      cq_entry_cnt,
      sq_thread_cpu,
      sq_thread_idle,
      ..IoUringParam::default()
    };
    let anon = if no_mmap {
      let (sqe_map, ring_map) = map_anon_pair(sq_entry_cnt, cq_entry_cnt, req_no_sqarray)?;
      // Both regions are page-aligned live mappings sized above the requested
      // geometry, and they stay owned by `anon` until the ring is built or this
      // function returns.
      param.sq_off.user_addr = sqe_map.base.addr() as u64;
      param.cq_off.user_addr = ring_map.base.addr() as u64;
      Some((sqe_map, ring_map))
    } else {
      None
    };
    let fd_raw = sys_io_uring_setup(sq_entry_cnt, &raw mut param)?;
    // SAFETY: setup returned a fresh descriptor that no other owner holds.
    let fd = unsafe { OwnedFd::from_raw_fd(fd_raw) };
    // The kernel reports the flags it actually accepted, which decide how the
    // ring regions are laid out.
    let no_sqarray = param.flag & IORING_SETUP_NO_SQARRAY != 0;
    let (sqe_map, ring_map, cq_map) = if let Some((sqe_map, ring_map)) = anon {
      let cq_map = MapRegion {
        base: ring_map.base,
        len: 0,
      };
      (sqe_map, ring_map, cq_map)
    } else {
      let sq_ring_len = if no_sqarray {
        KRING_SIZE
      } else {
        param.sq_off.array as usize + param.sq_entry_cnt as usize * size_of::<u32>()
      };
      let cq_ring_len = param.cq_off.cqe as usize + param.cq_entry_cnt as usize * size_of::<Cqe>();
      if param.feat_flag & IORING_FEAT_SINGLE_MMAP != 0 {
        let ring_map = map_file(&fd, sq_ring_len.max(cq_ring_len), IORING_OFF_SQ_RING)?;
        let cq_map = MapRegion {
          base: ring_map.base,
          len: 0,
        };
        let sqe_map = map_file(
          &fd,
          param.sq_entry_cnt as usize * size_of::<Sqe>(),
          IORING_OFF_SQES,
        )?;
        (sqe_map, ring_map, cq_map)
      } else {
        let ring_map = map_file(&fd, sq_ring_len, IORING_OFF_SQ_RING)?;
        let cq_map = map_file(&fd, cq_ring_len, IORING_OFF_CQ_RING)?;
        let sqe_map = map_file(
          &fd,
          param.sq_entry_cnt as usize * size_of::<Sqe>(),
          IORING_OFF_SQES,
        )?;
        (sqe_map, ring_map, cq_map)
      }
    };
    dont_fork(&sqe_map);
    dont_fork(&ring_map);
    dont_fork(&cq_map);

    let sq_base = ring_map.base;
    let cq_base = cq_map.base;
    let sq_off = param.sq_off;
    let cq_off = param.cq_off;
    // SAFETY: every offset below is one the kernel reported inside the mapped
    // ring regions, so each computed address stays within its mapping and the
    // two mask words are immutable after setup.
    let (sq_mask, cq_mask, sq_head, sq_tail, sq_flag, cq_head, cq_tail, cqe_ptr, sq_array) = unsafe {
      (
        sq_base
          .byte_add(sq_off.ring_mask as usize)
          .cast::<u32>()
          .read(),
        cq_base
          .byte_add(cq_off.ring_mask as usize)
          .cast::<u32>()
          .read(),
        sq_base
          .byte_add(sq_off.head as usize)
          .cast::<AtomicU32>()
          .cast_const(),
        sq_base
          .byte_add(sq_off.tail as usize)
          .cast::<AtomicU32>()
          .cast_const(),
        sq_base
          .byte_add(sq_off.flag as usize)
          .cast::<AtomicU32>()
          .cast_const(),
        cq_base
          .byte_add(cq_off.head as usize)
          .cast::<AtomicU32>()
          .cast_const(),
        cq_base
          .byte_add(cq_off.tail as usize)
          .cast::<AtomicU32>()
          .cast_const(),
        cq_base
          .byte_add(cq_off.cqe as usize)
          .cast::<Cqe>()
          .cast_const(),
        if no_sqarray {
          null_mut()
        } else {
          sq_base.byte_add(sq_off.array as usize).cast::<u32>()
        },
      )
    };
    if !no_sqarray {
      for idx in 0..param.sq_entry_cnt {
        // SAFETY: the SQ index array has one `u32` per entry and `idx` stays
        // below the negotiated depth.
        unsafe { sq_array.add(idx as usize).write(idx) };
      }
    }
    let sqe_ptr = sqe_map.base.cast::<Sqe>();
    let raw_fd = fd.as_raw_fd();
    let (enter_fd, ring_registered, reg_reg_ring) = register_ring_fd(raw_fd, param.feat_flag);
    let probe = run_probe(raw_fd, enter_fd, reg_reg_ring);
    // Cross-ring messages need only the probe entry; a kernel without it keeps
    // using the event descriptor.
    let msg_ring_ok = probe.has(op_code::OP_MSG_RING);
    let wake_inner = Arc::new(WakeInner::new(fd, msg_ring_ok)?);
    Ok(Self {
      enter_fd,
      ring_registered,
      reg_reg_ring,
      setup_flag: param.flag,
      setup_tier: SetupTier::Portable,
      feat_flag: param.feat_flag,
      no_iowait: param.feat_flag & IORING_FEAT_NO_IOWAIT != 0,
      submit_all: param.flag & IORING_SETUP_SUBMIT_ALL != 0,
      _sqe_map: sqe_map,
      _ring_map: ring_map,
      _cq_map: cq_map,
      sqe_ptr,
      sq_head,
      sq_tail,
      sq_flag,
      cq_head,
      cq_tail,
      cqe_ptr,
      sq_entry_cnt: param.sq_entry_cnt,
      cq_entry_cnt: param.cq_entry_cnt,
      cq_mask,
      sq_mask,
      sq_tail_raw: 0,
      sq_published: 0,
      cached_sq_head: 0,
      cq_head_raw: 0,
      sq_staged: SqOpCounters::default(),
      sq_submitted: SqOpCounters::default(),
      probe,
      wake_inner,
    })
  }
}
