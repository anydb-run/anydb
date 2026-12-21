//! Wire round-trip, EpochNotMatch regrouping, KeyLocked handling and keyspace
//! boundary validation for `TiKvClient::scan_lock`.

pub mod support;

use std::{net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KeyspaceCodec, KvClient, KvError, PdClient, ScanLockReq, TiKvTransport};
use anydb_kv_proto::{
  errorpb, kvrpcpb, metapb,
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req, batch_resp},
};
use anydb_tuple::encode_i64;
use hio::{ErrorKind, IoError, Runtime, chan::oneshot, tcp::listen};
use hipstr::LocalHipStr;
use prost::Message;
use support::{
  H2Server, bootstrap_channel, decode_query_region, encode, query_region_resp, region, scan_range,
  scan_resp, send_query_reply, send_unary, store_resp,
};

fn build_scan_lock_info(key: Vec<u8>, lock_ts: u64, primary: Vec<u8>) -> kvrpcpb::LockInfo {
  kvrpcpb::LockInfo {
    primary_lock: primary,
    lock_version: lock_ts,
    key,
    lock_ttl: 1_000,
    txn_size: 1,
    lock_type: kvrpcpb::Op::Put as i32,
    ..Default::default()
  }
}

fn logical_table_key(table_id: i64, suffix: &[u8]) -> Vec<u8> {
  let mut out = vec![b't'];
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(suffix);
  out
}

fn split_epoch_region(
  id: u64,
  start: Vec<u8>,
  end: Vec<u8>,
  store_id: u64,
  version: u64,
) -> metapb::Region {
  metapb::Region {
    id,
    start_key: start,
    end_key: end,
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 1,
      version,
    }),
    peer_li: vec![metapb::Peer {
      id: store_id,
      store_id,
      role: 0,
      is_witness: false,
    }],
    ..Default::default()
  }
}

#[test]
fn scan_lock_round_trips_regroups_on_epoch_mismatch_and_validates_keyspace() -> support::TestResult
{
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(7).expect("keyspace"), "ks_7");
    let start_logical = logical_table_key(1024, b"a");
    let mid_logical = logical_table_key(1024, b"m");
    let end_logical = logical_table_key(1024, b"z");
    let packed_start = codec.pack_key(&start_logical);
    let packed_mid = codec.pack_key(&mid_logical);
    let packed_end = codec.pack_key(&end_logical);
    let packed_key = codec.pack_key(&logical_table_key(1024, b"b"));
    let foreign_codec = KeyspaceCodec::new(KeyspaceId::new(9).expect("keyspace 9"), "ks_9");
    let foreign_key = foreign_codec.pack_key(b"bad_foreign");

    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd addr unavailable"))?;
    let store_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("store listener failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store addr unavailable"))?
      .to_string();

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, store_stop_rx) = oneshot::channel::<()>();

    let pd_start = encode(&packed_start);
    let pd_end = encode(&packed_end);
    let addr = store_addr.clone();
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      // 1. Initial region covering [start, end)
      let (id, raw) = srv.next_grpc_msg().await?;
      let mut query_head = None;
      if let Some(query) = decode_query_region(&raw) {
        let resp = query_region_resp(&query, vec![region(10, pd_start, pd_end, 1)]);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
      } else {
        let _ = scan_range(&raw)?;
        send_unary(
          &mut srv,
          id,
          &scan_resp(vec![region(10, pd_start, pd_end, 1)]),
        )
        .await?;
      }
      // 2. Store lookup for store_id = 1
      let (id, _) = srv.next_grpc_msg().await?;
      send_unary(&mut srv, id, &store_resp(&addr)).await?;
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let srv_start = packed_start.clone();
    let srv_mid = packed_mid.clone();
    let srv_end = packed_end.clone();
    let srv_key = packed_key.clone();
    let srv_foreign = foreign_key.clone();
    let store_server = hio::try_spawn_local(async move {
      let (stream, _) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut head_sent = false;
      let mut round = 0_u32;
      while let Ok((stream_id, raw)) = srv.next_grpc_msg().await {
        let batch = BatchCommandsRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        if !head_sent {
          srv.send_head(stream_id, false).await?;
          head_sent = true;
        }
        let mut req_id_li = Vec::with_capacity(batch.request_li.len());
        let mut resp_li = Vec::with_capacity(batch.request_li.len());
        for (req_id, req) in batch.request_id_li.into_iter().zip(batch.request_li) {
          req_id_li.push(req_id);
          let Some(batch_req::Cmd::ScanLock(scan_req)) = req.cmd else {
            continue;
          };
          let ctx = scan_req.context.as_ref().expect("context");
          assert!(ctx.not_fill_cache, "scan_lock must set not_fill_cache");
          assert!(!ctx.stale_read, "scan_lock must target region leader");
          assert_eq!(scan_req.max_version, 149);
          round = round.saturating_add(1);
          let reply = match round {
            1 => {
              // First request hits old epoch on [start, end): reply EpochNotMatch.
              assert_eq!(scan_req.start_key, srv_start);
              assert_eq!(scan_req.end_key, srv_end);
              kvrpcpb::ScanLockResponse {
                region_error: Some(Box::new(errorpb::Error {
                  epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
                    current_region_li: vec![
                      split_epoch_region(11, encode(&srv_start), encode(&srv_mid), 1, 2),
                      split_epoch_region(12, encode(&srv_mid), encode(&srv_end), 1, 2),
                    ],
                  })),
                  ..Default::default()
                })),
                ..Default::default()
              }
            }
            2 => {
              // Retried after regrouping: hits new region [start, mid).
              assert_eq!(scan_req.start_key, srv_start);
              assert_eq!(scan_req.end_key, srv_mid);
              kvrpcpb::ScanLockResponse {
                lock_li: vec![build_scan_lock_info(srv_key.clone(), 140, srv_key.clone())],
                ..Default::default()
              }
            }
            3 => {
              // Response carrying KeyLocked in `error`.
              kvrpcpb::ScanLockResponse {
                error: Some(Box::new(kvrpcpb::KeyError {
                  locked: Some(Box::new(build_scan_lock_info(
                    srv_key.clone(),
                    145,
                    srv_key.clone(),
                  ))),
                  ..Default::default()
                })),
                ..Default::default()
              }
            }
            _ => {
              // Foreign keyspace key must be rejected by build_page validation.
              kvrpcpb::ScanLockResponse {
                lock_li: vec![build_scan_lock_info(
                  srv_foreign.clone(),
                  120,
                  srv_foreign.clone(),
                )],
                ..Default::default()
              }
            }
          };
          resp_li.push(BatchResp {
            cmd: Some(batch_resp::Cmd::ScanLock(reply)),
          });
        }
        srv
          .send_msg(
            stream_id,
            &BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: req_id_li,
              transport_layer_load: 0,
              ..Default::default()
            },
          )
          .await?;
        if round >= 4 {
          let _ = store_stop_rx.await;
          break;
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let pd_ch = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(
      pd_ch,
      7,
      format!("127.0.0.1:{}", pd_addr.port()),
    ));
    let transport = TiKvTransport::from_pd(pd, Rc::new(boot_ch), None);
    let client = transport.client_for(codec.clone());

    let budget = TimeoutBudget::empty();
    let page1 = client
      .scan_lock(ScanLockReq {
        start: start_logical.clone(),
        end: end_logical.clone(),
        max_version: 149,
        limit: 16,
        max_byte: 4096,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::borrowed("internal_gc")),
      })
      .await?;
    assert_eq!(page1.region_id, 11);
    assert_eq!(page1.region_end, mid_logical);
    assert_eq!(page1.lock_li.len(), 1);
    assert_eq!(page1.lock_li[0].lock_ts, 140);
    assert_eq!(page1.next_start, None);

    let page2 = client
      .scan_lock(ScanLockReq {
        start: start_logical.clone(),
        end: end_logical.clone(),
        max_version: 149,
        limit: 16,
        max_byte: 4096,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::borrowed("internal_gc")),
      })
      .await?;
    assert_eq!(page2.lock_li.len(), 1);
    assert_eq!(page2.lock_li[0].lock_ts, 145);
    assert!(
      page2.next_start.is_some(),
      "KeyLocked response sets continuation cursor"
    );

    let foreign_err = client
      .scan_lock(ScanLockReq {
        start: start_logical,
        end: end_logical,
        max_version: 149,
        limit: 16,
        max_byte: 4096,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::borrowed("internal_gc")),
      })
      .await;
    assert!(
      matches!(foreign_err, Err(KvError::InvalidKeyspace(_))),
      "key outside target keyspace must fail build_page"
    );

    let _ = store_stop_tx.send(());
    let _ = pd_stop_tx.send(());
    let _ = boot_stop.send(());
    let _ = store_server.await;
    let _ = pd_server.await;
    let _ = boot_task.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
