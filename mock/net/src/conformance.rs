//! Trait-only contract conformance checks for `anydb_spi_net`.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};

use anydb_spi_net::{
  HandshakeOutcome, IdleSessionSpi, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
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
