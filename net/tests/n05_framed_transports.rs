//! N05 verification across plaintext TCP, encrypted TLS, and UDS local sockets:
//! half-frame reads, cancellation poisoning, zero idle staging bytes, and single vectored flush.

use std::{
  env::temp_dir, fs::remove_file, io, net::Ipv4Addr, process::id as process_id, rc::Rc,
  time::Duration,
};

use hio::{PlatDriver, current_net_core, tcp::TcpStream, tls::TlsConnector, uds::UnixStream};
use hio_buf::WriteRentExt;
use hio_cert::client::client_config_builder;
use hio_chan::oneshot;
use hio_conn::{
  Error, FRAME_HEAD_MAX, FrameCfg, FrameCodec, FrameHead, FramedStream, IoStream, ListenerCfg,
  NetListener, Result as NetResult, TlsAcceptorSlot, TlsSource,
};
use hio_exec::{sleep, timeout};
use hio_trait::AsyncWriteRent;
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{RootCertStore, pki_types::CertificateDer};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct TagLen;

impl FrameCodec for TagLen {
  const HEAD_LEN: usize = 5;

  fn parse(head: &[u8], max_frame: usize) -> NetResult<FrameHead> {
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if len < 4 {
      return Err(Error::FrameLength { len, min: 4 });
    }
    let total = len + 1;
    if total > max_frame {
      return Err(Error::FrameTooLarge {
        len: total,
        limit: max_frame,
      });
    }
    Ok(FrameHead {
      tag: head[0],
      total,
      body_at: 5,
    })
  }

  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]) {
    head[0] = tag;
    let len = u32::try_from(body_len.saturating_add(4)).unwrap_or(u32::MAX);
    head[1..5].copy_from_slice(&len.to_be_bytes());
  }
}

fn stream_cfg() -> FrameCfg {
  FrameCfg {
    read_chunk: 1024,
    flush_threshold: 1 << 20,
    max_frame: 1 << 20,
    idle_timeout: None,
  }
}

#[hio::test]
async fn uds_framed_half_frame_cancel_and_vectored_flush() -> io::Result<()> {
  let uds_path = temp_dir().join(format!("anydb_net_n05_uds_{}.sock", process_id()));
  let _ = remove_file(&uds_path);
  let listener =
    NetListener::<PlatDriver>::bind_uds(current_net_core(), &uds_path, ListenerCfg::default())
      .map_err(io::Error::other)?;
  let cfg = stream_cfg();
  let (uds_half_tx, uds_half_rx) = oneshot::channel::<()>();

  let server = async move {
    // 1. Half-frame split read + dual-segment vectored flush + zero idle buffer.
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream = FramedStream::<_, TagLen>::with_pool(conn.io, cfg, Rc::clone(&conn.pool));
    assert_eq!(stream.buffered_in(), 0);
    assert_eq!(stream.pending_out(), 0);

    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing uds split frame"))?;
    assert_eq!(frame.tag, b'U');
    assert_eq!(frame.body, b"uds-half-frame");
    assert_eq!(stream.buffered_in(), 0);

    stream
      .push_frame(b'R', &[1_u8; 40])
      .map_err(io::Error::other)?;
    stream
      .push_frame(b'S', &[2_u8; 2048])
      .map_err(io::Error::other)?;
    assert_eq!(stream.write_segment_cnt(), 2);
    stream.flush().await.map_err(io::Error::other)?;
    assert_eq!(stream.pending_out(), 0);

    // 2. Half-frame arrival followed by read cancellation leaves outbound fatal write intact.
    let conn_cancel = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut cancel_stream =
      FramedStream::<_, TagLen>::with_pool(conn_cancel.io, cfg, Rc::clone(&conn_cancel.pool));
    let _ = uds_half_rx.await;
    let timed = timeout(Duration::from_millis(35), cancel_stream.read_frame()).await;
    let _ = timed.expect_err("half-frame must time out before completion");
    assert!(cancel_stream.is_poisoned());
    cancel_stream
      .write_frame(b'E', b"cancelled")
      .await
      .map_err(io::Error::other)?;
    cancel_stream.flush().await.map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };

  let client_path = uds_path.clone();
  let client = async move {
    let mut raw = UnixStream::connect(current_net_core(), &client_path).await?;
    let mut encoded = vec![b'U'];
    encoded.extend_from_slice(&(4_u32 + 14).to_be_bytes());
    encoded.extend_from_slice(b"uds-half-frame");

    // Cut mid-header across two writes.
    raw.write_all(encoded[..3].to_vec()).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(15)).await;
    raw.write_all(encoded[3..].to_vec()).await.0?;
    raw.flush().await?;

    let mut resp = FramedStream::<_, TagLen>::with_pool(
      IoStream::Uds(raw),
      cfg,
      current_net_core().shared_pool(),
    );
    let r1 = resp
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing R"))?;
    assert_eq!((r1.tag, r1.body), (b'R', &[1_u8; 40][..]));
    let r2 = resp
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing S"))?;
    assert_eq!((r2.tag, r2.body), (b'S', &[2_u8; 2048][..]));

    // Second connection sends only a 3-byte partial header and awaits server fatal frame.
    let mut raw2 = UnixStream::connect(current_net_core(), &client_path).await?;
    raw2.write_all(vec![b'Q', 0, 0]).await.0?;
    raw2.flush().await?;
    let _ = uds_half_tx.send(());
    let mut resp2 = FramedStream::<_, TagLen>::with_pool(
      IoStream::Uds(raw2),
      cfg,
      current_net_core().shared_pool(),
    );
    let fatal = resp2
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing fatal"))?;
    assert_eq!((fatal.tag, fatal.body), (b'E', b"cancelled".as_slice()));
    Ok::<(), io::Error>(())
  };

  let res = timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ());
  let _ = remove_file(&uds_path);
  res
}

#[hio::test]
async fn tls_framed_half_frame_cancel_and_vectored_flush() -> io::Result<()> {
  let CertifiedKey { cert, signing_key } = generate_simple_self_signed(vec!["localhost".into()])
    .map_err(|_| io::Error::other("cert gen"))?;
  let cert_der = cert.der().to_vec();
  let key_der = signing_key.serialize_der();
  let slot = TlsAcceptorSlot::with_pool(
    TlsSource::der(cert_der.clone(), key_der),
    current_net_core().shared_pool(),
  )
  .map_err(io::Error::other)?;

  let mut root = RootCertStore::empty();
  let _ = root.add(CertificateDer::from(cert_der));
  let client_cfg = client_config_builder()
    .map_err(io::Error::other)?
    .with_root_certificates(root)
    .with_no_client_auth();
  let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());

  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let cfg = stream_cfg();
  let (tls_half_tx, tls_half_rx) = oneshot::channel::<()>();

  let server_slot = slot.clone();
  let server = async move {
    // 1. Half-frame split read over TLS + dual-segment vectored flush + zero idle buffer.
    let conn = listener
      .accept_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    let mut stream = FramedStream::<_, TagLen>::with_pool(conn.io, cfg, Rc::clone(&conn.pool));
    assert_eq!(stream.buffered_in(), 0);
    assert_eq!(stream.pending_out(), 0);

    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing tls split frame"))?;
    assert_eq!(frame.tag, b'T');
    assert_eq!(frame.body, b"tls-half-frame");
    assert_eq!(stream.buffered_in(), 0);

    stream
      .push_frame(b'A', &[3_u8; 40])
      .map_err(io::Error::other)?;
    stream
      .push_frame(b'B', &[4_u8; 2048])
      .map_err(io::Error::other)?;
    assert_eq!(stream.write_segment_cnt(), 2);
    stream.flush().await.map_err(io::Error::other)?;
    assert_eq!(stream.pending_out(), 0);

    // 2. Half-frame arrival followed by read cancellation poisons rx (`Cancelled`) and aborts TLS stream.
    let conn_cancel = listener
      .accept_tls(&server_slot)
      .await
      .map_err(io::Error::other)?;
    let ktls = matches!(&conn_cancel.io, IoStream::Tls(tls) if tls.is_ktls_offloaded());
    let mut cancel_stream =
      FramedStream::<_, TagLen>::with_pool(conn_cancel.io, cfg, Rc::clone(&conn_cancel.pool));
    let _ = tls_half_rx.await;
    sleep(Duration::from_millis(5)).await;
    let timed = timeout(
      Duration::from_millis(35),
      cancel_stream.wait_buffered_frame(),
    )
    .await;
    let _ = timed.expect_err("tls half-frame must time out");
    assert!(cancel_stream.is_poisoned());
    assert!(matches!(
      cancel_stream.read_frame().await,
      Err(Error::Cancelled)
    ));
    cancel_stream
      .write_frame(b'E', b"tls-cancelled")
      .await
      .map_err(io::Error::other)?;
    let flush_res = cancel_stream.flush().await;
    if ktls {
      assert!(
        flush_res.is_ok(),
        "kTLS decouples kernel rx/tx on read cancel, got {flush_res:?}"
      );
    } else {
      assert!(
        matches!(flush_res, Err(Error::Io(_))),
        "dropping in-flight userspace TLS read must abort TLS flush, got {flush_res:?}"
      );
    }
    Ok::<(), io::Error>(())
  };

  let (tls_done_tx, tls_done_rx) = oneshot::channel::<()>();
  let server = async move {
    let res = server.await;
    let _ = tls_done_tx.send(());
    res
  };

  let client = async move {
    let tcp = TcpStream::connect(current_net_core(), addr).await?;
    let mut tls = connector
      .connect("localhost", tcp)
      .await
      .map_err(io::Error::other)?;
    let mut encoded = vec![b'T'];
    encoded.extend_from_slice(&(4_u32 + 14).to_be_bytes());
    encoded.extend_from_slice(b"tls-half-frame");

    tls.write_all(encoded[..3].to_vec()).await.0?;
    tls.flush().await?;
    sleep(Duration::from_millis(15)).await;
    tls.write_all(encoded[3..].to_vec()).await.0?;
    tls.flush().await?;

    let mut resp = FramedStream::<_, TagLen>::with_pool(
      IoStream::Tls(tls),
      cfg,
      current_net_core().shared_pool(),
    );
    let r1 = resp
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing A"))?;
    assert_eq!((r1.tag, r1.body), (b'A', &[3_u8; 40][..]));
    let r2 = resp
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing B"))?;
    assert_eq!((r2.tag, r2.body), (b'B', &[4_u8; 2048][..]));

    let tcp2 = TcpStream::connect(current_net_core(), addr).await?;
    let mut tls2 = connector
      .connect("localhost", tcp2)
      .await
      .map_err(io::Error::other)?;
    tls2.write_all(vec![b'Q', 0, 0]).await.0?;
    tls2.flush().await?;
    let _ = tls_half_tx.send(());
    let _ = tls_done_rx.await;
    drop(tls2);
    Ok::<(), io::Error>(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}
