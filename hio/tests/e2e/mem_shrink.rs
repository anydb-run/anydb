//! Elastic pool and slab memory reclaim test after a 50k-op burst.

use std::{
  cell::{Cell, RefCell},
  io::{self, ErrorKind},
  net::Ipv4Addr,
  rc::Rc,
  time::Duration,
};

use hio::{
  Runtime,
  buf::{IoBufMut, ReadRentExt, SizeClass, WriteRentExt},
  net::{NetCore, SockCfg},
  tcp::{TcpListener, TcpStream},
  time::{sleep, timeout},
  r#trait::ReclaimHook,
};
use hio_slab::{PagedSlab, SLOT_PER_PAGE};

use super::rss_kb;

/// Round trips of the elastic memory burst.
const BURST_OP_CNT: usize = 50_000;

/// Connections carrying the burst concurrently.
const BURST_CONN_CNT: usize = 512;

/// Bytes of one burst frame.
const BURST_FRAME_LEN: usize = 8;

/// Pooled blocks held across the burst to pin the arena high-water mark.
const HOLD_BLOCK_CNT: usize = 50_000;

/// Micro-page slots allocated and freed by the slab burst.
const SLAB_SLOT_CNT: usize = 50_000;

/// Idle time that spans three full 1 Hz reclaim ticks.
const RECLAIM_WAIT: Duration = Duration::from_millis(3400);

/// Upper bound of one client or accept phase of the burst.
const BURST_TIMEOUT: Duration = Duration::from_secs(10);

/// Backlog of the burst listener, above the burst connection count.
const BURST_BACKLOG: i32 = 2048;

/// Connections one connect wave releases before pacing the next.
const CONNECT_WAVE_LEN: usize = 64;

/// Polls one wave may wait for the listener to accept it.
const WAVE_WAIT_LIMIT: usize = 2_000;

/// Consecutive idle poll slices tolerated before assuming the accept loop stalled.
const WAVE_STALL_LIMIT: usize = 100;

/// One short sleep yielding control to let the server drain a connect wave.
const WAVE_POLL_SLICE: Duration = Duration::from_millis(1);

/// Modulus that spreads payload bytes across the byte range.
const PATTERN_MOD: usize = 251;

/// Resident growth that makes the RSS comparison meaningful.
const RSS_PEAK_MIN_KB: u64 = 16 * 1024;

/// Resident drop the reclaim ticks must deliver.
const RSS_DROP_MIN_KB: u64 = 4 * 1024;

/// One reclaim hook around a paged slab, so the 1 Hz tick drives its trimming.
struct SlabHook {
  /// Slab trimmed by the executor tick.
  slab: RefCell<PagedSlab>,
}

impl ReclaimHook for SlabHook {
  fn on_reclaim(&self, now_ns: u64) {
    self.slab.borrow_mut().reclaim_idle(now_ns);
  }
}

/// Snapshot of the pool and slab water marks around the idle wait.
struct ShrinkStat {
  /// Arenas mapped at the burst baseline.
  arena_base: usize,
  /// Arenas mapped after the reclaim ticks.
  arena_final: usize,
  /// Bytes mapped at the burst baseline.
  mapped_base: usize,
  /// Bytes mapped after the reclaim ticks.
  mapped_final: usize,
  /// Micro pages allocated at the peak.
  page_peak: usize,
  /// Micro pages allocated after the reclaim ticks.
  page_final: usize,
}

/// A fifty-thousand-operation burst raises every water mark and idle reclaim
/// returns unowned arenas and micro pages to the allocator.
#[test]
fn elastic_rss_shrink_after_burst() -> io::Result<()> {
  // Every client stream and every accepted peer owns a descriptor, so the
  // burst is capped near half the soft limit: an `EMFILE` drops the listener
  // and turns the pending connections into resets.
  #[cfg(target_os = "linux")]
  let conn_cnt = {
    let mut lim = libc::rlimit {
      rlim_cur: 0,
      rlim_max: 0,
    };
    // SAFETY: `RLIMIT_NOFILE` is a valid selector and `lim` is a writable,
    // fully initialized `rlimit` for the duration of the call.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut lim) } == 0 {
      let avail = usize::try_from(lim.rlim_cur).unwrap_or(usize::MAX);
      ((avail.saturating_sub(64)) / 2).clamp(32, BURST_CONN_CNT)
    } else {
      BURST_CONN_CNT
    }
  };
  #[cfg(not(target_os = "linux"))]
  let conn_cnt = BURST_CONN_CNT;
  let rt = Runtime::new()?;
  let base_rss = rss_kb();
  let mut peak_rss = None;
  let mut final_rss = None;
  let mut stat = None;

  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    assert!(
      !core.pool().is_local_init(),
      "the pool starts uninitialised"
    );

    let slab = Rc::new(SlabHook {
      slab: RefCell::new(PagedSlab::with_min_keep_page(0)),
    });
    assert_eq!(slab.slab.borrow().live_page_cnt(), 0, "slab baseline");
    assert_eq!(
      core.pool().local_pool().total_arena_cnt(),
      0,
      "arena baseline"
    );
    let hook: Rc<dyn ReclaimHook> = slab.clone();
    let hook_id = hio::try_register_reclaim(hook).expect("register the slab hook");

    // Push the micro-page water mark, then free every slot.
    {
      let mut slab = slab.slab.borrow_mut();
      let key_li: Vec<_> = (0..SLAB_SLOT_CNT)
        .map(|idx| slab.alloc((idx % PATTERN_MOD) as u8, 0))
        .collect();
      for key in key_li {
        assert!(slab.free(key), "every slot returns");
      }
      assert_eq!(slab.live_slot_cnt(), 0);
    }
    let page_peak = slab.slab.borrow().live_page_cnt();
    assert!(
      page_peak >= SLAB_SLOT_CNT.div_ceil(SLOT_PER_PAGE),
      "the slab burst opens every micro page"
    );

    // Hold fifty thousand borrowed blocks so the arena high-water mark stays
    // resident while the connection burst runs.
    let mut hold_li = Vec::with_capacity(HOLD_BLOCK_CNT);
    for _ in 0..HOLD_BLOCK_CNT {
      let mut block = core.pool().alloc_class(SizeClass::K1);
      // SAFETY: only the first byte is written and then published.
      unsafe { block.as_uninit()[0].write(0x5a) };
      // SAFETY: exactly the first byte was just initialized.
      unsafe { block.set_len(1) };
      hold_li.push(block);
    }
    let local = core.pool().local_pool();
    let arena_base = local.total_arena_cnt();
    let mapped_base = local.mapped_byte_cnt();
    assert!(arena_base > 0, "the held blocks map arenas");

    // Fifty thousand round trips spread over the concurrent connection window.
    let listener = TcpListener::bind_with_opt(
      core.clone(),
      (Ipv4Addr::LOCALHOST, 0),
      &SockCfg::new().with_reuse_addr(true),
      BURST_BACKLOG,
    )?;
    let addr = listener.local_addr()?;
    let accepted = Rc::new(Cell::new(0usize));
    let accept_cnt = Rc::clone(&accepted);
    let server = hio::spawn_local(async move {
      for _ in 0..conn_cnt {
        let (mut stream, _peer) = listener.accept().await?;
        accept_cnt.set(accept_cnt.get() + 1);
        drop(hio::spawn_local(async move {
          let mut got = vec![0u8; BURST_FRAME_LEN];
          loop {
            let (res, back) = stream.read_exact(got).await;
            got = back;
            if res.is_err() {
              return;
            }
            let (res, back) = stream.write_all(got).await;
            got = back;
            if res.is_err() {
              return;
            }
          }
        }));
      }
      Ok::<_, io::Error>(())
    });

    let done = Rc::new(Cell::new(0usize));
    let mut join_li = Vec::with_capacity(conn_cnt);
    for worker_idx in 0..conn_cnt {
      let client_core = core.clone();
      let done = Rc::clone(&done);
      let frame = vec![(worker_idx % PATTERN_MOD) as u8; BURST_FRAME_LEN];
      join_li.push(hio::spawn_local(async move {
        let mut stream = TcpStream::connect(client_core.clone(), addr).await?;
        let mut got = vec![0u8; BURST_FRAME_LEN];
        loop {
          let finished = done.get();
          if finished >= BURST_OP_CNT {
            break;
          }
          // The runtime is single-core, so the read and the write below cannot
          // interleave with another worker between the check and the update.
          done.set(finished + 1);

          let mut block = client_core.pool().alloc_class(SizeClass::K2);
          // SAFETY: the loop initializes exactly the first `frame.len()` bytes,
          // which `set_len` publishes.
          for (slot, byte) in unsafe { block.as_uninit() }.iter_mut().zip(&frame) {
            slot.write(*byte);
          }
          // SAFETY: exactly `frame.len()` bytes were initialized above.
          unsafe { block.set_len(frame.len()) };
          let (res, _block) = stream.write_all(block).await;
          res?;
          let (res, back) = stream.read_exact(got).await;
          got = back;
          res?;
          if got != frame {
            return Err(io::Error::new(ErrorKind::InvalidData, "echo mismatch"));
          }
        }
        Ok::<_, io::Error>(())
      }));
      if (worker_idx + 1) % CONNECT_WAVE_LEN == 0 {
        // Pace the connect storm below the listener queue depth: yield until
        // the server drains the wave, but stop once the acceptor stays idle for
        // consecutive slices so a dead acceptor cannot stall the whole wave.
        let mut last = accepted.get();
        let mut stall_cnt = 0usize;
        for _ in 0..WAVE_WAIT_LIMIT {
          if (worker_idx + 1).saturating_sub(accepted.get()) < CONNECT_WAVE_LEN {
            break;
          }
          sleep(WAVE_POLL_SLICE).await;
          let now = accepted.get();
          if now == last {
            stall_cnt += 1;
            if stall_cnt >= WAVE_STALL_LIMIT {
              break;
            }
          } else {
            stall_cnt = 0;
            last = now;
          }
        }
      }
    }
    for join in join_li {
      timeout(BURST_TIMEOUT, join)
        .await
        .expect("client task timed out")
        .expect("client task")?;
    }
    timeout(BURST_TIMEOUT, server)
      .await
      .expect("accept task timed out")
      .expect("accept task")?;
    assert_eq!(done.get(), BURST_OP_CNT, "every operation ran once");

    peak_rss = rss_kb();
    drop(hold_li);

    // Three full 1 Hz reclaim ticks run while the runtime stays idle.
    sleep(RECLAIM_WAIT).await;

    let local = core.pool().local_pool();
    let arena_final = local.total_arena_cnt();
    let mapped_final = local.mapped_byte_cnt();
    let page_final = slab.slab.borrow().live_page_cnt();
    assert_eq!(
      local.live_block_cnt(SizeClass::K1),
      0,
      "no block is still borrowed"
    );
    assert_eq!(
      slab.slab.borrow().live_slot_cnt(),
      0,
      "no slot is still live"
    );
    assert!(hio::unregister_reclaim(hook_id), "the hook unregisters");

    final_rss = rss_kb();
    stat = Some(ShrinkStat {
      arena_base,
      arena_final,
      mapped_base,
      mapped_final,
      page_peak,
      page_final,
    });
    Ok::<_, io::Error>(())
  })?;

  let stat = stat.expect("the burst records its water marks");
  assert!(
    stat.arena_final < stat.arena_base,
    "idle arenas return to the allocator: {} -> {}",
    stat.arena_base,
    stat.arena_final
  );
  assert!(
    stat.mapped_final <= stat.mapped_base / 2,
    "mapped bytes at least halve: {} -> {}",
    stat.mapped_base,
    stat.mapped_final
  );
  assert!(
    stat.page_final <= stat.page_peak / 2,
    "idle micro pages at least halve: {} -> {}",
    stat.page_peak,
    stat.page_final
  );

  if let (Some(base), Some(peak), Some(last)) = (base_rss, peak_rss, final_rss)
    && peak >= base + RSS_PEAK_MIN_KB
  {
    assert!(
      last + RSS_DROP_MIN_KB <= peak,
      "resident memory returns: {peak} KiB -> {last} KiB (baseline {base} KiB)"
    );
  }
  Ok(())
}
