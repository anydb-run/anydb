//! Cross-OS behavior parity tests across Linux (`io_uring`), macOS (`kqueue`), and Windows (`IoRing`/`IOCP`)
//! covering Direct I/O, preallocation, fsync/dir sync, vectored I/O, preemption, WFQ `SchedGroup`,
//! `IoSched`, `Gate`, `AbortSource`, and `Sharded`.

#![cfg(all(feature = "fs", feature = "sync", feature = "mesh", feature = "macro"))]

use std::{
  cell::RefCell,
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all},
  hint::spin_loop,
  io,
  num::NonZeroU32,
  process::id,
  rc::Rc,
  time::{Duration, Instant},
};
#[cfg(target_os = "linux")]
use std::{
  fs::{OpenOptions, read, write},
  os::unix::fs::symlink,
  os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
};

#[cfg(target_os = "linux")]
use hio::ErrorKind;
use hio::{
  buf::{ALIGN_4K, AlignedBuf, BufError, IoBuf, PageArena, page_byte},
  fs::{self, IoClass, IoSched, open_opt},
  mesh::Sharded,
  rt::tuning::{
    DEFAULT_PREEMPT_SLICE_NS, SchedGroup, group_share, need_preempt, preempt_slice_ns, sched_group,
    set_group_share, set_preempt_slice_ns,
  },
  spawn_local, spawn_local_in,
  sync::{AbortSource, Gate, Semaphore, acquire_pair_timeout},
  topo::Placement,
  yield_now,
};
#[cfg(target_os = "linux")]
use libc::{O_DIRECT, off_t, pwrite};

/// Offset of the unaligned direct-I/O probe.
#[cfg(any(target_os = "linux", target_os = "windows"))]
const UNALIGNED_OFF: u64 = 1;

/// Length of the unaligned direct-I/O probe.
#[cfg(any(target_os = "linux", target_os = "windows"))]
const UNALIGNED_LEN: usize = 13;

/// Payload byte of the unaligned direct-I/O probe.
#[cfg(any(target_os = "linux", target_os = "windows"))]
const UNALIGNED_BYTE: u8 = 0xab;

struct SliceRestore(u64);

impl Drop for SliceRestore {
  fn drop(&mut self) {
    set_preempt_slice_ns(self.0);
  }
}

#[cfg(target_os = "linux")]
#[hio::test]
async fn exclusive_block_open_rejects_files_and_missing_targets() {
  let dir = temp_dir().join(format!("hio-block-open-{}", id()));
  create_dir_all(&dir).expect("mkdir");
  let path = dir.join("image");
  let alias = dir.join("alias");
  assert!(fs::open_block_exclusive(&path, 1).is_err());
  assert!(!path.exists());
  write(&path, b"preserve").expect("write fixture");
  symlink(&path, &alias).expect("symlink");
  for target in [&path, &alias, &dir] {
    let err = fs::open_block_exclusive(target, 0).expect_err("not a block device");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
  }
  assert_eq!(read(path).expect("read fixture"), b"preserve");
  remove_dir_all(dir).expect("cleanup");
}

#[hio::test]
async fn all_os_fs_direct_alloc_vectored_and_sync_dir() {
  let dir = temp_dir().join(format!("hio-all-os-fs-{}", id()));
  let _ = remove_dir_all(&dir);
  create_dir_all(&dir).expect("mkdir");

  let sched = IoSched::with_default();

  // Direct I/O aligned transfer + strict alignment error check on Linux/Windows.
  let direct_path = dir.join("direct.bin");
  if fs::direct_io()
    && let Ok(df) = open_opt()
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .direct(true)
      .open(&direct_path)
      .await
  {
    let mut abuf = AlignedBuf::with_zeroed(ALIGN_4K);
    abuf.as_mut_slice()[..8].copy_from_slice(b"directio");
    // SAFETY: `abuf` was zero-initialized to `ALIGN_4K` bytes.
    unsafe { abuf.set_len(ALIGN_4K) };
    let (wres, abuf) = df.write_all_at(abuf, 0).await;
    wres.expect("aligned direct write");
    df.sync_data().await.expect("direct sync_data");

    let (rres, rbuf) = df.read_exact_at(abuf, 0).await;
    rres.expect("aligned direct read");
    assert_eq!(&rbuf.as_init()[..8], b"directio");

    #[cfg(target_os = "linux")]
    {
      // Btrfs quietly turns an unaligned `O_DIRECT` write into a buffered one
      // instead of failing, so probe the raw kernel outcome on this very
      // directory and require `hio` to relay exactly that outcome.
      let probe_path = dir.join("direct-probe.bin");
      let probe = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(O_DIRECT)
        .open(&probe_path)
        .expect("open the raw O_DIRECT probe");
      // SAFETY: `probe` holds a live descriptor for the whole call, and the
      // payload is one initialized probe-sized range handed to `pwrite`.
      let raw_len = unsafe {
        pwrite(
          probe.as_raw_fd(),
          [UNALIGNED_BYTE; UNALIGNED_LEN].as_ptr().cast(),
          UNALIGNED_LEN,
          UNALIGNED_OFF as off_t,
        )
      };
      let raw_unaligned_err = raw_len < 0;

      let unaligned_buf = vec![UNALIGNED_BYTE; UNALIGNED_LEN];
      let (ures, _) = df.write_all_at(unaligned_buf, UNALIGNED_OFF).await;
      assert_eq!(
        ures.is_err(),
        raw_unaligned_err,
        "hio must relay the kernel's unaligned O_DIRECT outcome"
      );
    }
    #[cfg(target_os = "windows")]
    {
      let unaligned_buf = vec![UNALIGNED_BYTE; UNALIGNED_LEN];
      let (ures, _) = df.write_all_at(unaligned_buf, UNALIGNED_OFF).await;
      assert!(
        ures.is_err(),
        "NO_BUFFERING must propagate an unaligned transfer error"
      );
    }

    df.close().await.expect("close direct");
  }

  // Standard buffered file: preallocate + vectored writev_at/readv_at + sync_all + sync_dir.
  let wal_path = dir.join("wal.bin");
  let wf = open_opt()
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .open(&wal_path)
    .await
    .expect("open wal");
  wf.allocate(0, 64 * 1024).await.expect("allocate");
  wf.set_len(64 * 1024).await.expect("set_len");

  let part_li = vec![b"hdr-".to_vec(), b"vec-".to_vec(), b"payload".to_vec()];
  let (wres, _part_li) = sched.writev_at(IoClass::LATENCY, &wf, part_li, 0).await;
  assert_eq!(wres.expect("writev_at"), 15);
  wf.sync_data().await.expect("sync_data");
  wf.sync_all().await.expect("sync_all");

  let out_part_li = vec![vec![0u8; 4], vec![0u8; 4], vec![0u8; 7]];
  let (rres, out_part_li) = sched
    .readv_at(IoClass::STREAMING, &wf, out_part_li, 0)
    .await;
  assert_eq!(rres.expect("readv_at"), 15);
  assert_eq!(&out_part_li[0], b"hdr-");
  assert_eq!(&out_part_li[1], b"vec-");
  assert_eq!(&out_part_li[2], b"payload");
  wf.close().await.expect("close wal");

  fs::sync_dir(&dir).await.expect("sync_dir");
  let meta = fs::metadata(&wal_path).await.expect("metadata");
  assert!(meta.size >= 64 * 1024);

  let _ = remove_dir_all(&dir);
}

#[hio::test]
async fn all_os_page_arena_align_discard_and_drop() {
  // Four kernel pages is a valid mapping on every supported OS. The base page is
  // read at runtime because Apple silicon maps 16 KiB pages instead of 4 KiB.
  let page = page_byte();
  let arena_len = 4 * page;

  let mut arena = PageArena::try_new(arena_len).expect("map page arena");
  assert_eq!(arena.len(), arena_len);
  assert!(!arena.is_empty());
  assert_eq!(
    arena.as_ptr().addr() % page,
    0,
    "the mapping must start on a page boundary"
  );
  assert!(
    arena.as_slice().iter().all(|byte| *byte == 0),
    "fresh anonymous pages must read as zero"
  );

  arena.as_mut_slice()[..8].copy_from_slice(b"page-are");
  assert_eq!(&arena.as_slice()[..8], b"page-are");

  // Handing the whole mapping back to the kernel keeps it mapped and reusable.
  let discarded = arena
    .discard_range(0, arena_len)
    .expect("discard the whole arena");
  #[cfg(target_os = "linux")]
  if discarded {
    assert_eq!(
      arena.as_slice()[0],
      0,
      "dropped pages must read back as zero"
    );
  }
  // Only Linux reports whether whole pages were dropped, so the flag is unused
  // on the other targets that still run this probe.
  #[cfg(not(target_os = "linux"))]
  let _ = discarded;

  // A span outside the mapping is rejected instead of silently truncated.
  assert!(matches!(
    arena.discard_range(arena_len, 1),
    Err(BufError::SliceOutOfBound { .. })
  ));
  // A sub-page span covers no whole base page, so nothing is dropped.
  assert!(
    !arena
      .discard_range(1, 1)
      .expect("a sub-page discard stays inside the mapping")
  );

  // Capacity rounds up to a whole page, and an empty mapping is refused.
  let one_page = PageArena::try_new(1).expect("one byte still maps one page");
  assert_eq!(one_page.len(), page);
  drop(one_page);
  assert!(matches!(
    PageArena::try_new(0),
    Err(BufError::CapOverflow { .. })
  ));

  // Dropping the last owner unmaps the arena without any further call.
  drop(arena);
}

#[hio::test]
async fn all_os_preempt_and_sched_group_ratio() {
  let prev = preempt_slice_ns();
  let _restore = SliceRestore(prev);
  assert_eq!(prev, DEFAULT_PREEMPT_SLICE_NS);
  set_preempt_slice_ns(100_000);

  // A 200 ms wall-clock bail measures the host, not the timer: a preempted
  // task can burn the budget before the 100 us slice is armed. Bound the loop
  // by poll count instead; 10M checks span far more than one slice on every
  // supported target, so a working timer still returns early and a broken one
  // fails after a fixed number of polls.
  const SPIN_MAX: u64 = 10_000_000;
  let jh = spawn_local(async {
    for _ in 0..SPIN_MAX {
      if need_preempt() {
        return true;
      }
      spin_loop();
    }
    false
  });
  assert!(
    jh.await.expect("join"),
    "time slice must request preemption"
  );

  // Weighted SchedGroup ratio on shared core executor.
  let g_high = SchedGroup::from_raw(1).expect("group 1");
  let g_low = SchedGroup::from_raw(2).expect("group 2");
  set_group_share(g_high, NonZeroU32::new(1000).unwrap());
  set_group_share(g_low, NonZeroU32::new(100).unwrap());
  assert_eq!(group_share(g_high), 1000);
  assert_eq!(group_share(g_low), 100);

  // The weight is a long-run property, while one round is one sample of it: an
  // unrelated process can preempt either task for a whole burst on a shared
  // host, and a gate that runs this binary next to thirty others sees that
  // often. Retry a small number of rounds and require one of them to show the
  // ratio. A registry that lost the weight reads ~1:1 in every round, so the
  // retry costs no detection power.
  let mut last = (0usize, 0usize);
  for _round in 0..3 {
    let hit_cnt = Rc::new(RefCell::new((0usize, 0usize)));
    let stop = Rc::new(RefCell::new(false));
    // Burn a short fixed spin burst per yield so single-microsecond OS jitter
    // on loaded VMs cannot dominate a sub-microsecond empty `yield_now()` poll.
    let burst = Duration::from_micros(25);
    let h1 = spawn_local_in(g_high, {
      let hit_cnt = Rc::clone(&hit_cnt);
      let stop = Rc::clone(&stop);
      async move {
        assert_eq!(sched_group(), g_high);
        while !*stop.borrow() {
          let spin_start = Instant::now();
          while spin_start.elapsed() < burst {
            spin_loop();
          }
          hit_cnt.borrow_mut().0 += 1;
          if hit_cnt.borrow().0 >= 120 {
            *stop.borrow_mut() = true;
            break;
          }
          yield_now().await;
        }
      }
    });
    let h2 = spawn_local_in(g_low, {
      let hit_cnt = Rc::clone(&hit_cnt);
      let stop = Rc::clone(&stop);
      async move {
        assert_eq!(sched_group(), g_low);
        while !*stop.borrow() {
          let spin_start = Instant::now();
          while spin_start.elapsed() < burst {
            spin_loop();
          }
          hit_cnt.borrow_mut().1 += 1;
          yield_now().await;
        }
      }
    });
    h1.await.expect("high join");
    h2.await.expect("low join");
    last = *hit_cnt.borrow();
    if last.0 > last.1 * 3 {
      break;
    }
  }
  let (hi_n, lo_n) = last;
  assert!(
    hi_n > lo_n * 3,
    "expected 1000:100 WFQ high group ({hi_n}) to exceed low group ({lo_n}) in at least one of 3 rounds"
  );
}

#[hio::test]
async fn all_os_gate_abort_semaphore_and_sharded() {
  let gate = Rc::new(Gate::new());
  let g1 = gate.enter().expect("enter gate");
  let abort = Rc::new(AbortSource::new());
  let tok = abort.token();

  let waiter = spawn_local(async move {
    tok.aborted().await;
  });
  abort.abort();
  waiter.await.expect("abort wakeup");

  let sem = Rc::new(Semaphore::new(0));
  let timeout_err = sem
    .acquire_timeout(1, Duration::from_millis(5))
    .await
    .expect_err("zero permits must time out");
  let _ = timeout_err;

  // The facade exposes the two-dimension timed acquire: both permits come from
  // one atomic step and return when their leases drop.
  let cpu_slot = Semaphore::new(2);
  let mem_quota = Semaphore::new(1);
  let (cpu_permit, mem_permit) =
    acquire_pair_timeout(&cpu_slot, 1, &mem_quota, 1, Duration::from_millis(50))
      .await
      .expect("paired timeout acquire");
  assert_eq!(cpu_slot.available_permit(), 1);
  assert_eq!(mem_quota.available_permit(), 0);
  drop(cpu_permit);
  drop(mem_permit);
  assert_eq!(cpu_slot.available_permit(), 2);
  assert_eq!(mem_quota.available_permit(), 1);

  let closing = spawn_local({
    let gate = Rc::clone(&gate);
    async move { gate.close().await }
  });
  yield_now().await;
  assert!(gate.is_closed());
  assert!(gate.enter().is_err());
  drop(g1);
  closing.await.expect("gate close complete");

  // Multi-core Sharded start, invoke_on_all, map_reduce, stop.
  let mesh = Sharded::start(2, Placement::Auto, |core_idx: usize| {
    Ok::<_, io::Error>(core_idx + 10)
  })
  .expect("sharded start");
  let total = mesh
    .map_reduce(async |val| *val, 0_usize, |a, b| a + b)
    .await
    .expect("map_reduce");
  assert_eq!(total, 10 + 11);
  mesh.stop().await.expect("sharded stop");
}
