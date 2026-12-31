//! Dehydrating an idle channel into `IdleTcpSet` and rehydrating it.

use std::{io, net::Ipv4Addr, time::Duration};

use anydb_pg_net::{Conn, Error, IdleState, NetCfg, StreamCfg, connect_tcp};
use anydb_pg_server::{Incoming, Listener};
use hio::{
  current_net_core,
  idle::{IdleEvent, IdleKey, idle_set},
};
use hio_buf::WriteRentExt;
use hio_conn::TlsMode;
use hio_exec::{sleep, timeout};

const STARTUP_CODE: u32 = 0x0003_0000;

fn startup_message() -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&STARTUP_CODE.to_be_bytes());
  body.extend_from_slice(b"user\0postgres\0\0");
  let mut out = Vec::with_capacity(body.len() + 4);
  out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes());
  out.extend_from_slice(&body);
  out
}

fn net_cfg() -> NetCfg {
  NetCfg {
    tls: None,
    tls_mode: TlsMode::Disabled,
    stream: StreamCfg::default(),
    ..NetCfg::default()
  }
}

#[hio::test]
async fn idle_channel_parks_and_resumes_over_the_batch_watch() -> io::Result<()> {
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), net_cfg())?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    let first = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing first frame"))?
      .body
      .to_vec();
    conn.write_frame(b'Z', &first).await?;
    conn.flush().await?;

    // Nothing is buffered, so the channel can be dehydrated.
    let idle = conn.into_idle().map_err(io::Error::other)?;
    let IdleState { io, tls, cfg, pool } = idle;
    let mut set = idle_set()?;
    let idle = match set.park(io) {
      Ok(idle) => idle,
      Err((_stream, err)) => return Err(io::Error::from(err)),
    };
    let mut event_buf = [IdleEvent {
      key: IdleKey::from_u64(0),
      hup: false,
    }; 4];
    let ready = set.wait_ready(&mut event_buf).await?;
    assert!(ready > 0, "expected ready event for parked socket");
    assert!(
      event_buf[..ready].iter().any(|event| event.key == idle),
      "parked socket did not become ready"
    );
    let stream = set.unpark(idle)?;
    let mut conn = Conn::from_idle(
      None,
      IdleState {
        io: stream,
        tls,
        cfg,
        pool,
      },
    );
    let second = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing second frame"))?
      .body
      .to_vec();
    conn.write_frame(b'Z', &second).await?;
    conn.flush().await?;
    Ok((ready, second))
  };

  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    stream
      .push_frame(b'Q', b"first\0")
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    let first = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing first echo"))?
      .body
      .to_vec();
    stream
      .push_frame(b'Q', b"second\0")
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    let second = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing second echo"))?
      .body
      .to_vec();
    Ok((first, second))
  };

  let ((ready, srv_second), (first_echo, second_echo)) = timeout(Duration::from_secs(20), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("idle round trip timed out"))??;
  assert!(ready > 0);
  assert_eq!(srv_second, b"second\0");
  assert_eq!(first_echo, b"first\0");
  assert_eq!(second_echo, b"second\0");
  Ok(())
}

#[hio::test]
async fn buffered_bytes_reject_dehydration() -> io::Result<()> {
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), net_cfg())?;
  let addr = listener.tcp_addr()?;

  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    // Read one frame and leave the second one buffered inside the channel.
    let first = conn
      .read_frame()
      .await?
      .ok_or_else(|| io::Error::other("missing first frame"))?
      .body
      .to_vec();
    let idle_res = conn.into_idle();
    Ok((first, idle_res))
  };

  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    stream
      .push_frame(b'Q', b"one\0")
      .map_err(io::Error::other)?;
    stream
      .push_frame(b'Q', b"two\0")
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    Ok(())
  };

  let ((first, idle_res), ()) = timeout(Duration::from_secs(20), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("buffered rejection timed out"))??;
  assert_eq!(first, b"one\0");
  assert!(
    matches!(idle_res, Err(Error::IdleWouldBlock)),
    "buffered channel must not dehydrate"
  );
  Ok(())
}

#[hio::test]
async fn idle_timeout_covers_only_the_readiness_wait() -> io::Result<()> {
  let listener = Listener::bind_tcp(current_net_core(), (Ipv4Addr::LOCALHOST, 0), net_cfg())?;
  let addr = listener.tcp_addr()?;
  let server = async move {
    let conn = match listener.accept().await {
      Ok(Incoming::Conn(conn)) => conn,
      _ => return Err(io::Error::other("expected a session")),
    };
    let mut conn = *conn;
    conn.read_startup().await?;
    conn
      .stream
      .set_idle_timeout(Some(Duration::from_millis(50)));
    let timed_out = matches!(conn.read_frame().await, Err(Error::IdleTimeout));
    // The readiness wait timed out; no in-flight read was cancelled.
    let poisoned = conn.stream.is_poisoned();
    Ok((timed_out, poisoned))
  };
  let client = async move {
    let mut stream = connect_tcp(&addr.ip().to_string(), addr.port(), StreamCfg::default())
      .await
      .map_err(io::Error::other)?;
    stream.io_mut().write_all(startup_message()).await.0?;
    stream.flush().await.map_err(io::Error::other)?;
    // Keep the connection open while the server waits for its deadline.
    sleep(Duration::from_millis(500)).await;
    Ok(())
  };
  let ((timed_out, poisoned), ()) = timeout(Duration::from_secs(15), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("idle timeout test timed out"))??;
  assert!(timed_out, "expected an idle timeout");
  assert!(!poisoned, "idle timeout poisoned the channel");
  Ok(())
}
