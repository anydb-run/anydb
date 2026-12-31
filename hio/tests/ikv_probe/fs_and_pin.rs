//! Direct I/O, WAL file-system primitives, and core-pinning probe tests.

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use std::io::ErrorKind;
#[cfg(unix)]
use std::path::PathBuf;
use std::{
  env::temp_dir,
  ffi::OsString,
  fs::{create_dir_all, remove_dir_all, remove_file},
  path::Path,
  process::id,
};

#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use hio::topo;
use hio::{
  Runtime,
  buf::{ALIGN_4K, AlignedBuf, IoBuf},
  fs::{self, Advise, open_opt},
  topo::Placement,
};
use hio_trait::IoDriver;

use super::{page_byte, page_ok};

/// WAL reservation handed to `File::allocate`.
const WAL_RESERVE: u64 = 64 * 1024;
/// WAL length after the header and one 4 KiB frame.
const WAL_LEN: u64 = 2 * ALIGN_4K as u64;
/// Durable WAL header written at offset zero.
const WAL_HDR: &[u8] = b"ikv-wal-header";

/// Opens a Direct I/O probe file, writes and reads back a 4 KiB `AlignedBuf`.
async fn direct_probe(path: &Path) -> bool {
  let df = match open_opt()
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .direct(true)
    .open(path)
    .await
  {
    Ok(df) => df,
    // Some file systems (tmpfs, network mounts) reject an unbuffered open even
    // though the backend supports it; the buffered WAL path still runs. Clean up
    // any inode the failed open may have created before falling through.
    Err(_err) => {
      let _ = remove_file(path);
      return false;
    }
  };
  assert!(
    df.driver().cap().direct_io,
    "direct handle lost its direct capability"
  );

  let mut abuf = AlignedBuf::with_zeroed(ALIGN_4K);
  assert_eq!(
    abuf.as_mut_slice().as_ptr() as usize % ALIGN_4K,
    0,
    "AlignedBuf is not 4 KiB aligned",
  );
  abuf
    .as_mut_slice()
    .iter_mut()
    .enumerate()
    .for_each(|(idx, byte)| *byte = page_byte(idx));
  // SAFETY: `with_zeroed(ALIGN_4K)` initialized the whole capacity before the fill.
  unsafe { abuf.set_len(ALIGN_4K) };
  let (wres, abuf) = df.write_all_at(abuf, 0).await;
  wres.expect("direct write");
  df.sync_data().await.expect("direct sync_data");

  // Read back into the same aligned buffer, proving the driver restores it.
  let (rres, abuf) = df.read_exact_at(abuf, 0).await;
  rres.expect("direct read");
  assert!(page_ok(abuf.as_init()), "direct round trip mismatched");

  df.close().await.expect("direct close");
  fs::remove_file(path).await.expect("remove direct probe");
  true
}

#[test]
fn ikv_fs_primitive_direct_alloc_sync_and_dir() {
  let dir = temp_dir().join(format!("hio-ikv-fs-{}", id()));
  let _ = remove_dir_all(&dir);
  create_dir_all(&dir).expect("mkdir");

  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let sub_dir = dir.join("wal");
    fs::create_dir_all(&sub_dir).await.expect("create_dir_all");

    // Linux 4.9 tmpfs creates a zero-byte inode before rejecting `O_DIRECT`
    // with `EINVAL`, so keeping the probe in `dir` keeps the WAL `sub_dir`
    // isolated for the later `read_dir` assertion.
    let direct_path = dir.join("probe.tmp");
    // tmpfs and network mounts reject unbuffered opens, so a disk-backed
    // `/var/tmp` is the second candidate; the buffered WAL path runs regardless.
    #[cfg(unix)]
    let probe_path_li = vec![
      direct_path.clone(),
      PathBuf::from("/var/tmp").join(format!("hio-ikv-direct-{}", id())),
    ];
    #[cfg(not(unix))]
    let probe_path_li = vec![direct_path.clone()];
    let mut direct_done = false;
    if rt.driver().cap().direct_io {
      for probe_path in &probe_path_li {
        if direct_probe(probe_path).await {
          direct_done = true;
          break;
        }
      }
    }
    #[cfg(target_os = "macos")]
    assert!(
      direct_done,
      "macOS must accept a Direct I/O open on the test file system",
    );
    if !direct_done {
      eprintln!("direct probe skipped: no candidate accepted an unbuffered open");
    }

    // WAL reservation, header rewrite, frame write, full sync, advice, resize,
    // then a durable directory entry.
    let wal_path = sub_dir.join("000001.log");
    let wf = open_opt()
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .open(&wal_path)
      .await
      .expect("open wal");
    wf.allocate(0, WAL_RESERVE).await.expect("allocate wal");
    let (wres, _) = wf.write_all_at(WAL_HDR.to_vec(), 0).await;
    wres.expect("write wal header");
    wf.sync_data().await.expect("sync_data");

    let mut frame = AlignedBuf::with_zeroed(ALIGN_4K);
    frame
      .as_mut_slice()
      .iter_mut()
      .enumerate()
      .for_each(|(idx, byte)| *byte = page_byte(idx));
    // SAFETY: the whole allocation is zero-initialized.
    unsafe { frame.set_len(ALIGN_4K) };
    let frame_off = ALIGN_4K as u64;
    let (wres, _frame) = wf.write_all_at(frame, frame_off).await;
    wres.expect("write wal frame");
    // Strictest flush: on macOS this is `F_FULLFSYNC`, not a page-cache fsync.
    wf.sync_all().await.expect("sync_all");
    wf.sync_barrier().await.expect("sync_barrier");

    let mut rbuf = AlignedBuf::with_zeroed(ALIGN_4K);
    // SAFETY: the whole allocation is zero-initialized.
    unsafe { rbuf.set_len(ALIGN_4K) };
    let (rres, rbuf) = wf.read_exact_at(rbuf, frame_off).await;
    rres.expect("read wal frame");
    assert!(page_ok(rbuf.as_init()), "WAL frame mismatched");

    wf.advise(0, WAL_LEN, Advise::DontNeed)
      .await
      .expect("advise DontNeed");
    wf.set_len(ALIGN_4K as u64).await.expect("truncate wal");
    assert_eq!(
      wf.stat().await.expect("stat truncated").size,
      ALIGN_4K as u64
    );
    wf.set_len(WAL_LEN).await.expect("extend wal");
    assert_eq!(wf.stat().await.expect("stat extended").size, WAL_LEN);
    wf.sync_all().await.expect("sync_all after resize");
    wf.close().await.expect("close wal");

    // A fresh read proves the bytes and the length reached the file.
    let body = fs::read(&wal_path).await.expect("reopen wal");
    assert_eq!(body.len() as u64, WAL_LEN, "WAL length after resize");
    assert!(body.starts_with(WAL_HDR), "WAL header not durable");
    assert!(
      body[frame_off as usize..].iter().all(|&byte| byte == 0),
      "extended WAL tail must be zero",
    );

    fs::sync_dir(&sub_dir).await.expect("sync_dir");
    let entry_li = fs::read_dir(&sub_dir).await.expect("read_dir");
    assert_eq!(entry_li.len(), 1, "only the WAL file should remain");
    assert!(entry_li[0].is_file, "read_dir entry is not a file");
    let file_li = fs::list_file_li(&sub_dir).await.expect("list_file_li");
    assert_eq!(file_li, vec![OsString::from("000001.log")]);

    let renamed = sub_dir.join("000001.wal");
    fs::rename(&wal_path, &renamed).await.expect("rename wal");
    fs::sync_dir(&sub_dir).await.expect("sync_dir after rename");
    assert_eq!(
      fs::metadata(&renamed).await.expect("metadata").size,
      WAL_LEN,
    );
    assert_eq!(
      fs::list_file_li(&sub_dir).await.expect("list after rename"),
      vec![OsString::from("000001.wal")],
    );
  });

  let _ = remove_dir_all(&dir);
}

#[test]
fn ikv_run_each_pins_every_core() {
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  {
    let err = hio::run_each(2, Placement::PerfCoreFirst, |_ctx| async move {})
      .expect_err("Apple Silicon lacks hard CPU pinning");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
  }
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  {
    let out = hio::run_each(2, Placement::PerfCoreFirst, |ctx| async move {
      (ctx.core_idx, ctx.cpu.id, topo::pin_verify(ctx.cpu.id))
    })
    .expect("run_each");
    assert!(!out.is_empty(), "run_each scheduled no core");
    for (idx, &(core_idx, cpu, verified)) in out.iter().enumerate() {
      assert_eq!(core_idx, idx, "core index is not dense");
      assert!(verified, "core {idx} on CPU {cpu} lost its pin");
    }
  }
}
