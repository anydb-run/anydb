//! r32b01: QueryRegion stream shape mismatch and reconnect recovery.

pub mod support;

use std::{cell::Cell, error::Error, net::Ipv4Addr, rc::Rc};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::PdClient;
use anydb_kv_proto::pdpb::{QueryRegionRequest, QueryRegionResponse};
use hio::{Either, IoError, Runtime, chan::oneshot, select, tcp::listen, try_spawn_local};
use support::{H2Server, decode_query_region, encode, query_region_resp, region};

#[test]
fn query_region_recovers_from_mismatched_frame_and_stream_close()
-> Result<(), Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let (stop, mut stopped) = oneshot::channel::<()>();
    let request_cnt = Rc::new(Cell::new(0_u32));
    let server_cnt = Rc::clone(&request_cnt);
    let server = try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut head_id_li: Vec<u32> = Vec::new();
      let mut closed_id_li: Vec<u32> = Vec::new();
      let mut valid_sent = 0_u32;
      loop {
        let (id, raw) = match select(srv.next_grpc_msg(), &mut stopped).await {
          Either::Left(Ok(pair)) => pair,
          Either::Left(Err(_)) | Either::Right(_) => break,
        };
        let Some(req) = decode_query_region(raw.as_slice()) else {
          continue;
        };
        assert_eq!(req.key_li.len(), 1);
        let seq = server_cnt.get().saturating_add(1);
        server_cnt.set(seq);
        if seq == 1 {
          // First frame returns a map that cannot belong to the request.
          if !head_id_li.contains(&id) {
            srv.send_head(id, false).await?;
            head_id_li.push(id);
          }
          let bad = QueryRegionResponse::default();
          srv.send_msg(id, &bad).await?;
          continue;
        }
        if closed_id_li.contains(&id) {
          continue;
        }
        let resp = query_region_resp(&req, vec![region(9, Vec::new(), Vec::new(), 1)]);
        if !head_id_li.contains(&id) {
          srv.send_head(id, false).await?;
          head_id_li.push(id);
        }
        srv.send_msg(id, &resp).await?;
        valid_sent = valid_sent.saturating_add(1);
        if valid_sent == 1 {
          // Close this response stream so the next call must reopen it.
          srv.send_head(id, true).await?;
          closed_id_li.push(id);
        }
      }
      assert!(head_id_li.len() >= 2);
      Ok::<(), IoError>(())
    })?;
    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
    let key = encode(b"r32b01_key");
    for _ in 0..2 {
      let req = QueryRegionRequest {
        header: None,
        need_bucket: true,
        id_li: Vec::new(),
        key_li: vec![key.clone()],
        prev_key_li: Vec::new(),
      };
      let resp = pd.query_region(req).await?;
      assert_eq!(resp.key_id_map, vec![9]);
      assert!(resp.regions_by_id.contains_key(&9));
    }
    assert!(
      request_cnt.get() >= 3,
      "mismatch retry + two successful calls must each use one frame"
    );
    stop.send(()).map_err(|_| "stop failed")?;
    server.await??;
    Ok(())
  })
}
