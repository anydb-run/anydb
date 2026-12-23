//! Trait-only contract conformance checks for `anydb_spi_net`.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_spi_net::{
  AlignedByteStream, AsyncByteStream, CoreHook, FrameCodec, HandshakeOutcome, IdleSessionSpi,
  ProtocolServerSpi, RawConn, ResumedConn, RunOutcome, TlsReloadWatcher, TlsSnapshot,
};
use hio_buf::AlignedBuf;
use hio_sync::AbortSource;

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

async fn join2<A, B>(fut_a: A, fut_b: B) -> (A::Output, B::Output)
where
  A: Future,
  B: Future,
{
  let mut a = pin!(fut_a);
  let mut b = pin!(fut_b);
  let mut out_a = None;
  let mut out_b = None;
  poll_fn(|cx| {
    if out_a.is_none()
      && let Poll::Ready(val) = a.as_mut().poll(cx)
    {
      out_a = Some(val);
    }
    if out_b.is_none()
      && let Poll::Ready(val) = b.as_mut().poll(cx)
    {
      out_b = Some(val);
    }
    if let (Some(_), Some(_)) = (&out_a, &out_b)
      && let (Some(va), Some(vb)) = (out_a.take(), out_b.take())
    {
      return Poll::Ready((va, vb));
    }
    Poll::Pending
  })
  .await
}

/// Verifies streaming transfer, flush, half-close EOF, and post-shutdown write rejection.
pub async fn check_async_byte_stream<L, R>(
  left: &mut L,
  right: &mut R,
  payload: &[u8],
) -> Result<(), Box<str>>
where
  L: AsyncByteStream,
  R: AsyncByteStream,
{
  let empty_read = right
    .read_into(&mut [])
    .await
    .map_err(|err| Box::<str>::from(format!("empty read failed: {err}")))?;
  check(empty_read == 0, "empty read_into must return 0")?;

  left
    .write_all(&[])
    .await
    .map_err(|err| Box::<str>::from(format!("empty write failed: {err}")))?;

  let (write_res, read_res) = join2(
    async {
      left.write_all(payload).await?;
      left.flush().await?;
      left.shutdown().await
    },
    async {
      let mut out = Vec::with_capacity(payload.len());
      let mut chunk = [0_u8; 7];
      loop {
        let read_len = right.read_into(&mut chunk).await?;
        if read_len == 0 {
          break;
        }
        out.extend_from_slice(&chunk[..read_len]);
      }
      Ok::<Vec<u8>, anydb_spi_net::NetErr>(out)
    },
  )
  .await;

  write_res.map_err(|err| Box::<str>::from(format!("stream write/shutdown failed: {err}")))?;
  let received = read_res.map_err(|err| Box::<str>::from(format!("stream read failed: {err}")))?;
  check(received == payload, "received bytes do not match payload")?;
  check(
    left.write_all(b"x").await.is_err(),
    "write_all after shutdown must fail",
  )?;
  Ok(())
}

/// Verifies aligned buffer transfer and length truncation across a connected stream pair.
pub async fn check_aligned_byte_stream<L, R>(
  left: &mut L,
  right: &mut R,
  payload: &[u8],
) -> Result<(), Box<str>>
where
  L: AlignedByteStream,
  R: AlignedByteStream,
{
  let src = AlignedBuf::from_slice(payload);
  let target_len = payload.len();
  let (write_res, read_res) = join2(left.write_aligned(&src), async {
    let mut out = Vec::with_capacity(target_len);
    while out.len() < target_len {
      let cap = (target_len - out.len()).max(1);
      let mut dst = AlignedBuf::with_zeroed(cap);
      let read_len = right.read_aligned(&mut dst).await?;
      if read_len == 0 {
        break;
      }
      if dst.len() != read_len {
        return Err(anydb_spi_net::NetErr::Protocol(
          "read_aligned did not truncate buffer to read length".into(),
        ));
      }
      out.extend_from_slice(dst.as_slice());
    }
    Ok::<Vec<u8>, anydb_spi_net::NetErr>(out)
  })
  .await;

  write_res.map_err(|err| Box::<str>::from(format!("write_aligned failed: {err}")))?;
  let received = read_res.map_err(|err| Box::<str>::from(format!("read_aligned failed: {err}")))?;
  check(
    received == payload,
    "aligned received bytes do not match payload",
  )?;
  Ok(())
}

/// Verifies partial-prefix buffering, coalesced decode, and oversized rejection on [`FrameCodec`].
pub fn check_frame_codec<C>(
  codec: &mut C,
  frame_a: &C::Frame,
  frame_b: &C::Frame,
  oversized_frame: Option<&C::Frame>,
) -> Result<(), Box<str>>
where
  C: FrameCodec,
  C::Frame: PartialEq,
{
  let mut empty_rx = Vec::new();
  let empty_dec = codec
    .decode_frame(&mut empty_rx)
    .map_err(|err| Box::<str>::from(format!("decode on empty buffer failed: {err}")))?;
  check(
    empty_dec.is_none(),
    "decode_frame on empty buffer must return None",
  )?;

  let mut wire_a = Vec::new();
  codec
    .encode_frame(frame_a, &mut wire_a)
    .map_err(|err| Box::<str>::from(format!("encode frame_a failed: {err}")))?;
  let mut wire_full = wire_a.clone();
  codec
    .encode_frame(frame_b, &mut wire_full)
    .map_err(|err| Box::<str>::from(format!("encode frame_b failed: {err}")))?;

  let mut rx = Vec::new();
  if wire_a.len() > 1 {
    let prefix_len = wire_a.len() / 2;
    rx.extend_from_slice(&wire_full[..prefix_len]);
    let partial = codec
      .decode_frame(&mut rx)
      .map_err(|err| Box::<str>::from(format!("decode on partial frame failed: {err}")))?;
    check(
      partial.is_none(),
      "decode_frame on partial prefix must return None",
    )?;
    check(
      rx.len() == prefix_len,
      "decode_frame must preserve unconsumed partial bytes",
    )?;
    rx.extend_from_slice(&wire_full[prefix_len..]);
  } else {
    rx.extend_from_slice(&wire_full);
  }

  let dec_a = codec
    .decode_frame(&mut rx)
    .map_err(|err| Box::<str>::from(format!("decode frame_a failed: {err}")))?;
  check(
    dec_a.as_ref() == Some(frame_a),
    "first decoded frame did not match frame_a",
  )?;
  let dec_b = codec
    .decode_frame(&mut rx)
    .map_err(|err| Box::<str>::from(format!("decode frame_b failed: {err}")))?;
  check(
    dec_b.as_ref() == Some(frame_b),
    "second decoded frame did not match frame_b",
  )?;
  check(
    rx.is_empty(),
    "decode_frame must consume all decoded bytes",
  )?;
  let trailing = codec
    .decode_frame(&mut rx)
    .map_err(|err| Box::<str>::from(format!("trailing decode failed: {err}")))?;
  check(
    trailing.is_none(),
    "decode_frame after draining buffer must return None",
  )?;

  if let Some(big) = oversized_frame {
    let mut scratch = Vec::new();
    check(
      codec.encode_frame(big, &mut scratch).is_err(),
      "encode_frame must reject oversized frame",
    )?;
  }
  Ok(())
}

/// Verifies cancel secret matching, metadata, and dehydrate/rehydrate round-trip on [`IdleSessionSpi`].
pub fn check_idle_session<S>(
  session: &mut S,
  valid_secret: &[u8],
  invalid_secret: &[u8],
) -> Result<(), Box<str>>
where
  S: IdleSessionSpi,
{
  let _timeout = session.idle_timeout_ms();
  check(
    session.idle_meta().is_some(),
    "idle_meta must return Some for parkable session",
  )?;
  check(
    session.verify_cancel(valid_secret),
    "verify_cancel must accept valid secret",
  )?;
  check(
    !session.verify_cancel(invalid_secret),
    "verify_cancel must reject invalid secret",
  )?;

  let overlay = session
    .dehydrate_overlay()
    .ok_or_else(|| Box::<str>::from("initial dehydrate_overlay returned None"))?;
  check(
    !overlay.payload.is_empty(),
    "dehydrated overlay payload must be non-empty",
  )?;
  check(
    session.dehydrate_overlay().is_none(),
    "second dehydrate_overlay must return None when already empty",
  )?;
  check(
    session.rehydrate_overlay(&[]).is_err(),
    "rehydrate_overlay must reject empty payload",
  )?;
  session
    .rehydrate_overlay(&overlay.payload)
    .map_err(|err| Box::<str>::from(format!("rehydrate_overlay failed: {err}")))?;

  let round_trip = session
    .dehydrate_overlay()
    .ok_or_else(|| Box::<str>::from("dehydrate_overlay after rehydrate returned None"))?;
  check(
    round_trip.payload == overlay.payload,
    "dehydrate/rehydrate overlay payload mismatch",
  )?;
  session
    .rehydrate_overlay(&round_trip.payload)
    .map_err(|err| Box::<str>::from(format!("final rehydrate_overlay failed: {err}")))?;
  Ok(())
}

/// Verifies admission, drain gating, and close sequencing on a draining [`CoreHook`].
pub fn check_core_hook<H>(hook: &H, core_id: usize) -> Result<(), Box<str>>
where
  H: CoreHook,
{
  hook.on_core_enter(core_id);
  let lease1 = hook
    .on_conn_accept(core_id, 1)
    .map_err(|err| Box::<str>::from(format!("first on_conn_accept failed: {err}")))?;
  let lease2 = hook
    .on_conn_accept(core_id, 2)
    .map_err(|err| Box::<str>::from(format!("second on_conn_accept failed: {err}")))?;
  hook.on_conn_resume(core_id, 1);
  hook.on_drain_start(core_id);
  check(
    hook.on_conn_accept(core_id, 3).is_err(),
    "on_conn_accept after on_drain_start must fail",
  )?;
  drop(lease1);
  hook.on_conn_close(core_id, 1);
  drop(lease2);
  hook.on_conn_close(core_id, 2);
  Ok(())
}

/// Verifies handshake, active execution, optional park/resume, and close on [`ProtocolServerSpi`].
pub async fn check_protocol_server_spi<S, F>(
  server: &S,
  raw: RawConn<S::TcpStream, S::UdsStream>,
  client: F,
) -> Result<(), Box<str>>
where
  S: ProtocolServerSpi,
  F: Future<Output = Result<(), Box<str>>>,
{
  let abort = AbortSource::new();
  let token = abort.token();
  let srv_fut = async move {
    let outcome = server
      .handshake(raw, token.clone())
      .await
      .map_err(|err| Box::<str>::from(format!("protocol handshake failed: {err}")))?;
    let mut conn = match outcome {
      HandshakeOutcome::Conn(conn) => conn,
      HandshakeOutcome::Cancel => {
        return Err(Box::from("unexpected cancel handshake outcome"));
      }
    };
    let mut park_cnt = 0_usize;
    loop {
      match server
        .run_active(conn, token.clone(), Duration::from_millis(5))
        .await
      {
        RunOutcome::Closed => break,
        RunOutcome::Idle(req) => {
          park_cnt += 1;
          check(
            park_cnt <= 4,
            "protocol server stayed idle across repeated resumes without closing",
          )?;
          let idle_req = *req;
          let resumed = ResumedConn {
            id: park_cnt as u64,
            io: idle_req.io,
            tls: idle_req.tls,
            abort: idle_req.abort,
            rx_prefix: Vec::new(),
            session: idle_req.session,
          };
          conn = server
            .resume(resumed, token.clone())
            .await
            .map_err(|err| Box::<str>::from(format!("protocol resume failed: {err}")))?;
        }
      }
    }
    let _ = server.handle_cancel(0, b"");
    Ok(())
  };
  let (srv_res, client_res) = join2(srv_fut, client).await;
  client_res?;
  srv_res
}

/// Verifies pending wait, wakeup on publish, and monotonic snapshot semantics on [`TlsReloadWatcher`].
pub async fn check_tls_reload_watcher<W>(
  watcher: &W,
  after_ver: u64,
  publish: impl FnOnce() -> Result<(), Box<str>>,
) -> Result<TlsSnapshot, Box<str>>
where
  W: TlsReloadWatcher,
{
  if let Some(snap) = watcher.current() {
    check(
      snap.ver <= after_ver,
      "initial snapshot version must not exceed after_ver before publish",
    )?;
  }
  let mut wait_fut = pin!(watcher.wait_changed(after_ver));
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  check(
    wait_fut.as_mut().poll(&mut cx).is_pending(),
    "wait_changed must stay pending before a newer snapshot is published",
  )?;
  publish()?;
  let snap = wait_fut
    .await
    .map_err(|err| Box::<str>::from(format!("wait_changed failed: {err}")))?;
  check(
    snap.ver > after_ver,
    "published snapshot version must exceed after_ver",
  )?;
  let cur = watcher
    .current()
    .ok_or_else(|| Box::<str>::from("watcher current() returned None after publish"))?;
  check(
    cur.ver >= snap.ver,
    "watcher current() version regressed behind wait_changed snapshot",
  )?;
  let repeat = watcher
    .wait_changed(after_ver)
    .await
    .map_err(|err| Box::<str>::from(format!("repeat wait_changed failed: {err}")))?;
  check(
    repeat.ver >= snap.ver,
    "repeat wait_changed returned older version than published snapshot",
  )?;
  Ok(snap)
}
