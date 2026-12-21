//! PD microservice discovery HTTP body framing regression tests.

pub mod support;

use std::{error, io, net::Ipv4Addr};

use anydb_kv::PdClient;
use anydb_kv_proto::tsopb;
use hio::{
  IoError, IoResult, JoinHandle, Runtime,
  buf::{LocalBuf, WriteRentExt},
  chan::oneshot,
  tcp::{TcpListener, listen},
};
use support::{H2Server, finish_http, http::read_request_head, send_unary};

type TestResult = Result<(), Box<dyn error::Error>>;

fn chunked_reply(chunks: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::from(
    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
  );
  for chunk in chunks {
    out.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
    out.extend_from_slice(chunk);
    out.extend_from_slice(b"\r\n");
  }
  out.extend_from_slice(b"0\r\n\r\n");
  out
}

fn fixed_reply(status: u16, declared_len: usize, body: &[u8]) -> Vec<u8> {
  let mut out = format!(
    "HTTP/1.1 {status} test\r\ncontent-type: application/json\r\ncontent-length: {declared_len}\r\nconnection: close\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(body);
  out
}

async fn serve_http(
  listener: TcpListener,
  replies: Vec<Vec<u8>>,
) -> IoResult<()> {
  for reply in replies {
    let (mut stream, _) = listener.accept().await?;
    let _head = read_request_head(&mut stream).await?;
    stream
      .write_all(LocalBuf::copy_from_slice(&reply))
      .await
      .0?;
  }
  Ok(())
}

async fn spawn_tso_server()
-> Result<(u16, oneshot::OneshotTx<()>, JoinHandle<IoResult<()>>), Box<dyn error::Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let port = listener.local_addr()?.port();
  let (stop, stopped) = oneshot::channel::<()>();
  let task = hio::try_spawn_local(async move {
    let (stream, _) = listener.accept().await?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let (id, _raw) = srv.next_grpc_msg().await?;
    let resp = tsopb::FindGroupByKeyspaceIDResponse {
      header: Some(tsopb::ResponseHeader {
        cluster_id: 9,
        error: None,
        keyspace_id: Some(0),
        keyspace_group_id: 1,
      }),
      keyspace_group: Some(tsopb::KeyspaceGroup {
        id: 1,
        user_kind: String::new(),
        split_state: None,
        member_li: vec![tsopb::KeyspaceGroupMember {
          address: format!("127.0.0.1:{port}"),
          is_primary: true,
        }],
      }),
      mod_revision: 1,
    };
    send_unary(&mut srv, id, &resp).await?;
    let _ = stopped.await;
    Ok::<(), IoError>(())
  })
  .map_err(|_| io::Error::other("tso server spawn failed"))?;
  Ok((port, stop, task))
}



#[test]
fn pd_discovery_reads_all_chunked_members() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (tso_port, tso_stop, tso_task) = spawn_tso_server().await?;
    let first = b"[{\"service-addr\":\"ftp://127.0.0.1:1\"},".to_vec();
    let second = format!("{{\"service-addr\":\"127.0.0.1:{tso_port}\"}}]").into_bytes();
    let reply = chunked_reply(&[&first, &second]);
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let http_port = listener.local_addr()?.port();
    let http_task = hio::try_spawn_local(serve_http(listener, vec![reply]))
      .map_err(|_| io::Error::other("http server spawn failed"))?;
    let (channel, stop, task) = support::bootstrap_channel().await?;
    let pd = PdClient::with_channel(channel, 9, format!("http://127.0.0.1:{http_port}"));
    pd.refresh_tso_primary().await?;
    http_task.await.map_err(|_| io::Error::other("http join failed"))??;
    finish_http(tso_stop, vec![tso_task]).await?;
    finish_http(stop, vec![task]).await?;
    Ok(())
  })
}

#[test]
fn pd_discovery_rejects_truncated_and_oversized_bodies() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (tso_port, _tso_stop, tso_task) = spawn_tso_server().await?;
    let body = format!("[{{\"service-addr\":\"127.0.0.1:{tso_port}\"}}]");
    let truncated = fixed_reply(200, body.len() + 64, body.as_bytes());
    let rejected = fixed_reply(500, 0, b"");
    let rejected_again = fixed_reply(500, 0, b"");
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let http_port = listener.local_addr()?.port();
    let http_task = hio::try_spawn_local(serve_http(listener, vec![truncated, rejected]))
      .map_err(|_| io::Error::other("http server spawn failed"))?;
    let (channel, stop, task) = support::bootstrap_channel().await?;
    let pd = PdClient::with_channel(channel, 9, format!("http://127.0.0.1:{http_port}"));
    let error = pd
      .refresh_tso_primary()
      .await
      .expect_err("a truncated discovery body must fail");
    assert!(
      error
        .to_string()
        .contains("pd microservice discovery request failed"),
      "got {error}"
    );
    http_task.await.map_err(|_| io::Error::other("http join failed"))??;
    tso_task.cancel();
    finish_http(stop, vec![task]).await?;

    let (tso_port, _tso_stop, tso_task) = spawn_tso_server().await?;
    let prefix = format!("[{{\"service-addr\":\"127.0.0.1:{tso_port}\"}}\n");
    let first = format!("{prefix}{}\n", " ".repeat(40 * 1024)).into_bytes();
    let second = format!("{}]", " ".repeat(30 * 1024)).into_bytes();
    let oversized = chunked_reply(&[&first, &second]);
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let http_port = listener.local_addr()?.port();
    let http_task = hio::try_spawn_local(serve_http(listener, vec![oversized, rejected_again]))
      .map_err(|_| io::Error::other("http server spawn failed"))?;
    let (channel, stop, task) = support::bootstrap_channel().await?;
    let pd = PdClient::with_channel(channel, 9, format!("http://127.0.0.1:{http_port}"));
    let error = pd
      .refresh_tso_primary()
      .await
      .expect_err("an oversized discovery body must fail");
    assert!(
      error
        .to_string()
        .contains("pd microservice discovery request failed"),
      "got {error}"
    );
    http_task.await.map_err(|_| io::Error::other("http join failed"))??;
    tso_task.cancel();
    finish_http(stop, vec![task]).await?;
    Ok(())
  })
}
