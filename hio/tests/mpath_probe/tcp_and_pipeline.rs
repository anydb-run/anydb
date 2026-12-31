//! TCP simultaneous-open duplex framing and UDS agent plus `msync` pipeline tests.

#[cfg(unix)]
use std::{
  env, fs as sys_fs,
  path::{Path, PathBuf},
  process,
  thread::{self, ThreadId},
};
use std::{
  io::{self, ErrorKind},
  net::Ipv4Addr,
  rc::Rc,
};

use hio::{
  Runtime,
  buf::{AsyncReadRent, AsyncWriteRentVec, LocalBufMut, ReadRentExt, WriteRentExt},
  net::{Domain, NetCore, Shutdown, SockCfg},
  sync::{Mutex, Notify},
  tcp::{BoundTcpSock, DEFAULT_BACKLOG, TcpSock, TcpStream},
  time::timeout,
};
#[cfg(unix)]
use hio::{
  buf::AlignedBuf,
  fs::{self, open_opt},
  r#trait::RemoteWake,
  uds::{UnixListener, UnixStream},
};

use super::{IO_TIMEOUT, pooled_block};

/// Bytes of one TCP duplex frame, matching one 2 KB pool block.
const FRAME_LEN: usize = 2048;

/// Frames each direction of the duplex stream carries.
const FRAME_CNT: usize = 128;

/// Byte filled by the first duplex peer.
const DIR_A: u8 = 0xa1;

/// Byte filled by the second duplex peer.
const DIR_B: u8 = 0x5c;

/// Requests one agent session serves.
#[cfg(unix)]
const AGENT_REQ_CNT: usize = 8;

/// Payload bytes of one agent request.
#[cfg(unix)]
const AGENT_REQ_LEN: usize = 64;

/// SSH agent sign-response message number.
#[cfg(unix)]
const SSH_AGENT_SIGN_RESPONSE: u8 = 14;

/// Small files written atomically in one concurrent wave.
#[cfg(unix)]
const WAVE_CNT: usize = 64;

/// Payload bytes of one small file.
#[cfg(unix)]
const SMALL_LEN: usize = 1024;

/// Bytes of the bulk file copied through one reused stage.
#[cfg(unix)]
const BIG_LEN: usize = 256 * 1024;

/// Bytes one staged bulk copy moves per iteration.
#[cfg(unix)]
const CHUNK_LEN: usize = 32 * 1024;

/// Temporary directory removed when the test ends, whatever the outcome.
#[cfg(unix)]
struct TempDir {
  /// Directory owned by the guard.
  path: PathBuf,
}

#[cfg(unix)]
impl TempDir {
  /// Creates a fresh directory named for `tag`.
  fn new(tag: &str) -> io::Result<Self> {
    let path = env::temp_dir().join(format!("hio-mpath-{tag}-{}", process::id()));
    let _ = sys_fs::remove_dir_all(&path);
    sys_fs::create_dir_all(&path)?;
    Ok(Self { path })
  }
}

#[cfg(unix)]
impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = sys_fs::remove_dir_all(&self.path);
  }
}

/// Local socket path kept below the macOS `SUN_LEN` bound.
#[cfg(unix)]
fn sock_path(dir: &Path) -> PathBuf {
  let path = dir.join("agent.sock");
  if path.as_os_str().len() < 96 {
    return path;
  }
  Path::new("/tmp").join(format!("hio-mpath-{}.sock", process::id()))
}

/// Writes one `[u16_be len, payload]` frame from two pooled segments.
///
/// The two buffers travel as an array, so the iovec table stays on the stack and
/// the call allocates no `Vec` for the scatter list.
async fn write_frame<W: AsyncWriteRentVec>(
  sink: &mut W,
  core: &NetCore,
  payload: &[u8],
) -> io::Result<()> {
  let len = u16::try_from(payload.len())
    .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "frame is longer than u16"))?;
  let head = pooled_block(core, &len.to_be_bytes());
  let body = pooled_block(core, payload);
  let (res, _, _pair) = sink.write_vec_all([head, body]).await;
  res.map_err(Into::into)
}

/// Reads one `[u16_be len, payload]` frame.
async fn read_frame<R: AsyncReadRent>(src: &mut R) -> io::Result<Vec<u8>> {
  let (res, head) = src.read_exact(LocalBufMut::with_cap(2)).await;
  res.map_err(io::Error::from)?;
  let head = head.as_slice();
  let len = usize::from(u16::from_be_bytes([head[0], head[1]]));
  let (res, body) = src.read_exact(vec![0u8; len]).await;
  res.map_err(io::Error::from)?;
  Ok(body)
}

/// Binds one reuse-enabled TCP socket on an ephemeral local port.
fn bound_tcp(core: &NetCore) -> io::Result<BoundTcpSock> {
  TcpSock::with_opt(
    core.clone(),
    Domain::V4,
    SockCfg::new()
      .with_reuse_addr(true)
      .with_reuse_port(true)
      .with_nodelay(true),
  )
  .bind((Ipv4Addr::LOCALHOST, 0))
  .map_err(io::Error::from)
}

/// Builds one connected pair, preferring a true simultaneous open.
///
/// Both peers bind a reuse-enabled local port and dial at once. A zero-latency
/// loopback pair can complete the first dial before the second socket enters
/// `SYN_SENT`, which the kernel answers with a refusal; that case falls back to
/// the same reuse-bound sockets coordinated through one listener.
async fn tcp_pair(core: &NetCore) -> io::Result<((TcpStream, TcpStream), bool)> {
  let a = bound_tcp(core)?;
  let a_addr = a.local_addr()?;
  let b = bound_tcp(core)?;
  let b_addr = b.local_addr()?;
  let dial_a = hio::spawn_local(async move { a.connect(b_addr).await });
  let dial_b = hio::spawn_local(async move { b.connect(a_addr).await });
  let sim = async {
    let a = dial_a.await.expect("dial a task")?;
    let b = dial_b.await.expect("dial b task")?;
    Ok::<_, io::Error>((a, b))
  };
  match timeout(IO_TIMEOUT, sim).await {
    Ok(Ok(pair)) => Ok((pair, true)),
    Ok(Err(err)) if err.kind() == ErrorKind::ConnectionRefused => {
      let server = bound_tcp(core)?;
      let server_addr = server.local_addr()?;
      let listener = server.listen(DEFAULT_BACKLOG)?;
      let client = bound_tcp(core)?.connect(server_addr).await?;
      let (accepted, _peer) = listener.accept().await?;
      listener.close().await?;
      Ok(((accepted, client), false))
    }
    Ok(Err(err)) => Err(err),
    Err(_elapsed) => Err(io::Error::new(
      ErrorKind::TimedOut,
      "simultaneous open timed out",
    )),
  }
}

/// Waits until `flag` turns true, parking on `notify` between checks.
async fn wait_flag(flag: &Mutex<bool>, notify: &Notify) {
  loop {
    if *flag.lock().await {
      return;
    }
    notify.notified().await;
  }
}

/// 64-bit FNV-1a digest of `data`, computed on the external compute thread.
#[cfg(unix)]
fn fnv(data: &[u8]) -> u64 {
  const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
  const PRIME: u64 = 0x0000_0100_0000_01b3;
  data.iter().fold(OFFSET, |hash, &byte| {
    (hash ^ u64::from(byte)).wrapping_mul(PRIME)
  })
}

/// Both peers bind reuse-enabled local ports and dial concurrently; the split
/// halves then exchange length-framed payloads in both directions.
#[test]
fn tcp_simultaneous_open_duplex_framing() -> io::Result<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    // Both dials are queued before either completion is awaited, which is the
    // simultaneous-open shape `mpath-link-tcp::connect_reuse` uses.
    let ((a, b), sim_open) = tcp_pair(&core).await?;
    #[cfg(target_os = "macos")]
    assert!(sim_open, "macOS loopback completes a simultaneous open");
    if !sim_open {
      eprintln!(
        "mpath: loopback refused the zero-latency simultaneous open; using the coordinated fallback"
      );
    }
    assert_eq!(a.local_addr()?.ip(), Ipv4Addr::LOCALHOST);
    assert_eq!(b.local_addr()?.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(a.local_addr()?.port(), b.local_addr()?.port());
    assert_eq!(a.peer_addr()?, b.local_addr()?);
    assert_eq!(b.peer_addr()?, a.local_addr()?);

    let (mut a_rd, mut a_wr) = a.into_split();
    let (mut b_rd, mut b_wr) = b.into_split();
    let a_done = Rc::new(Mutex::new(false));
    let b_done = Rc::new(Mutex::new(false));
    let a_notify = Rc::new(Notify::new());
    let b_notify = Rc::new(Notify::new());

    // Direction A -> B: one writer and one reader run as independent local
    // tasks on the same core, so both directions make progress at once.
    let (a_wr_core, a_rd_flag, a_rd_notify) =
      (core.clone(), Rc::clone(&a_done), Rc::clone(&a_notify));
    let send_a = hio::spawn_local(async move {
      for _ in 0..FRAME_CNT {
        write_frame(&mut a_wr, &a_wr_core, &[DIR_A; FRAME_LEN]).await?;
      }
      wait_flag(&a_rd_flag, &a_rd_notify).await;
      a_wr.shutdown(Shutdown::Write).await?;
      Ok::<_, io::Error>(())
    });
    let recv_a = hio::spawn_local(async move {
      let mut byte_cnt = 0usize;
      for _ in 0..FRAME_CNT {
        let frame = read_frame(&mut a_rd).await?;
        assert_eq!(frame.len(), FRAME_LEN, "frame header round-trips");
        assert!(
          frame.iter().all(|&byte| byte == DIR_B),
          "A reads only B's payload"
        );
        byte_cnt += frame.len();
      }
      *a_done.lock().await = true;
      a_notify.notify_one();
      Ok::<_, io::Error>(byte_cnt)
    });

    let (b_wr_core, b_rd_flag, b_rd_notify) =
      (core.clone(), Rc::clone(&b_done), Rc::clone(&b_notify));
    let send_b = hio::spawn_local(async move {
      for _ in 0..FRAME_CNT {
        write_frame(&mut b_wr, &b_wr_core, &[DIR_B; FRAME_LEN]).await?;
      }
      wait_flag(&b_rd_flag, &b_rd_notify).await;
      b_wr.shutdown(Shutdown::Write).await?;
      Ok::<_, io::Error>(())
    });
    let recv_b = hio::spawn_local(async move {
      let mut byte_cnt = 0usize;
      for _ in 0..FRAME_CNT {
        let frame = read_frame(&mut b_rd).await?;
        assert_eq!(frame.len(), FRAME_LEN);
        assert!(frame.iter().all(|&byte| byte == DIR_A));
        byte_cnt += frame.len();
      }
      *b_done.lock().await = true;
      b_notify.notify_one();
      Ok::<_, io::Error>(byte_cnt)
    });

    send_a.await.expect("send a task")?;
    send_b.await.expect("send b task")?;
    let got_a = recv_a.await.expect("recv a task")?;
    let got_b = recv_b.await.expect("recv b task")?;
    assert_eq!(got_a, FRAME_CNT * FRAME_LEN);
    assert_eq!(got_b, FRAME_CNT * FRAME_LEN);
    Ok::<_, io::Error>(())
  })
}

/// One UDS agent session serves length-prefixed request/response messages, then
/// the `msync` pipeline writes 64 small files atomically and copies a bulk file
/// through one reused stage while an external thread computes and wakes the core.
#[cfg(unix)]
#[test]
fn uds_agent_and_sync_pipeline() -> io::Result<()> {
  let dir = TempDir::new("pipeline")?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));

    // Local agent wire protocol: `[u32_be len, request]` in, `[u32_be len,
    // kind, u32_be body_len, body]` out.
    let path = sock_path(&dir.path);
    let _ = sys_fs::remove_file(&path);
    let listener = UnixListener::bind(core.clone(), &path)?;
    let agent_core = core.clone();
    let agent = hio::spawn_local(async move {
      let mut stream = listener.accept().await?;
      let mut served = 0usize;
      loop {
        let (res, head) = stream.read_exact(LocalBufMut::with_cap(4)).await;
        if let Err(err) = res {
          if err.kind() == ErrorKind::UnexpectedEof {
            break;
          }
          return Err(io::Error::from(err));
        }
        let head = head.as_slice();
        let req_len = usize::try_from(u32::from_be_bytes([head[0], head[1], head[2], head[3]]))
          .expect("request length fits usize");
        if req_len == 0 {
          break;
        }
        let (res, body) = stream.read_exact(vec![0u8; req_len]).await;
        res.map_err(io::Error::from)?;
        let mut reply = Vec::with_capacity(5 + body.len());
        reply.push(SSH_AGENT_SIGN_RESPONSE);
        reply.extend_from_slice(
          &u32::try_from(body.len())
            .expect("reply length fits u32")
            .to_be_bytes(),
        );
        reply.extend_from_slice(&body);
        let reply_len = u32::try_from(reply.len()).expect("framed reply fits u32");
        let head_buf = pooled_block(&agent_core, &reply_len.to_be_bytes());
        let body_buf = pooled_block(&agent_core, &reply);
        // A local stream serves no scatter/gather write, so the two segments
        // leave one after the other on the same handle.
        let (res, _buf) = stream.write_all(head_buf).await;
        res.map_err(io::Error::from)?;
        let (res, _buf) = stream.write_all(body_buf).await;
        res.map_err(io::Error::from)?;
        served += 1;
      }
      listener.close().await?;
      Ok::<usize, io::Error>(served)
    });

    let mut client = UnixStream::connect(core.clone(), &path).await?;
    for idx in 0..AGENT_REQ_CNT {
      let req = vec![(idx as u8).wrapping_add(1); AGENT_REQ_LEN];
      let head = pooled_block(
        &core,
        &u32::try_from(req.len())
          .expect("request length fits u32")
          .to_be_bytes(),
      );
      let body = pooled_block(&core, &req);
      let (res, _buf) = client.write_all(head).await;
      res.map_err(io::Error::from)?;
      let (res, _buf) = client.write_all(body).await;
      res.map_err(io::Error::from)?;

      let (res, rhead) = client.read_exact(LocalBufMut::with_cap(4)).await;
      res.map_err(io::Error::from)?;
      let rhead = rhead.as_slice();
      let reply_len = usize::try_from(u32::from_be_bytes([rhead[0], rhead[1], rhead[2], rhead[3]]))
        .expect("reply length fits usize");
      let (res, reply) = client.read_exact(vec![0u8; reply_len]).await;
      res.map_err(io::Error::from)?;
      assert_eq!(reply[0], SSH_AGENT_SIGN_RESPONSE);
      assert_eq!(&reply[1..5], &(req.len() as u32).to_be_bytes());
      assert_eq!(&reply[5..], req.as_slice());
    }
    // A zero-length prefix ends the session.
    let end = pooled_block(&core, &0u32.to_be_bytes());
    let (res, _buf) = client.write_all(end).await;
    res.map_err(io::Error::from)?;
    assert_eq!(agent.await.expect("agent task")?, AGENT_REQ_CNT);
    client.close().await?;
    let _ = sys_fs::remove_file(&path);

    // One wave of 64 concurrent atomic writes: the owned buffer goes straight to
    // `write_all_at`, then `.part` is renamed over the target.
    let done = Rc::new(Mutex::new(Vec::with_capacity(WAVE_CNT)));
    let mut join_li = Vec::with_capacity(WAVE_CNT);
    for idx in 0..WAVE_CNT {
      let root = dir.path.clone();
      let done = Rc::clone(&done);
      join_li.push(hio::spawn_local(async move {
        let part = root.join(format!("{idx:04}.part"));
        let target = root.join(format!("{idx:04}.dat"));
        let data = vec![idx as u8; SMALL_LEN];
        let file = open_opt()
          .write(true)
          .create(true)
          .truncate(true)
          .open(&part)
          .await?;
        // The buffer comes back, so the write kept the original allocation
        // instead of copying the payload.
        let (res, _back) = file.write_all_at(data, 0).await;
        res.map_err(io::Error::from)?;
        file.close().await?;
        fs::rename(&part, &target).await?;
        done.lock().await.push(idx);
        Ok::<(), io::Error>(())
      }));
    }
    for join in join_li {
      join.await.expect("file wave task")?;
    }
    assert_eq!(done.lock().await.len(), WAVE_CNT);
    for idx in 0..WAVE_CNT {
      let got = fs::read(dir.path.join(format!("{idx:04}.dat"))).await?;
      assert_eq!(got.len(), SMALL_LEN);
      assert!(got.iter().all(|&byte| byte == idx as u8));
    }
    fs::sync_dir(&dir.path).await?;

    // The compute pool hands a digest to an ordinary worker thread; its
    // completion reaches the core through `RemoteWake`, and the same handle is
    // signalled by the worker itself before the bulk copy resumes.
    let src_data: Vec<u8> = (0..BIG_LEN)
      .map(|idx| (idx as u8).wrapping_mul(31))
      .collect();
    let want_hash = fnv(&src_data);
    let worker_data = src_data.clone();
    let wake = rt.local_wake();
    let main_id: ThreadId = thread::current().id();
    let compute = rt.spawn_blocking(move || {
      let hash = fnv(&worker_data);
      let woke = wake.wake().is_ok();
      (thread::current().id(), hash, woke)
    });
    let (worker_id, got_hash, woke) = compute.await?;
    assert_ne!(worker_id, main_id, "the compute job runs off the core");
    assert_eq!(got_hash, want_hash);
    assert!(woke, "the worker thread wakes the core through RemoteWake");

    // Bulk copy through one reused aligned stage: `read_exact_at` and
    // `write_all_at` hand the same buffer back on every span.
    let src_path = dir.path.join("bulk.src");
    let dst_path = dir.path.join("bulk.dst");
    fs::write(&src_path, &src_data).await?;
    let src = open_opt().read(true).open(&src_path).await?;
    let dst = open_opt()
      .write(true)
      .create(true)
      .truncate(true)
      .open(&dst_path)
      .await?;
    let mut stage = AlignedBuf::with_zeroed(CHUNK_LEN);
    let mut off = 0usize;
    while off < BIG_LEN {
      let (res, back) = src.read_exact_at(stage, off as u64).await;
      res.map_err(io::Error::from)?;
      stage = back;
      let (res, back) = dst.write_all_at(stage, off as u64).await;
      res.map_err(io::Error::from)?;
      stage = back;
      off += CHUNK_LEN;
    }
    src.close().await?;
    dst.close().await?;
    assert_eq!(
      fs::read(&dst_path).await?,
      src_data,
      "the bulk copy is exact"
    );
    Ok::<_, io::Error>(())
  })
}
