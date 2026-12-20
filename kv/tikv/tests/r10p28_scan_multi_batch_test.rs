//! r10p28: multi-range snapshot scans batch same-store ranges and isolate
//! per-range region errors.

pub mod support;

use std::{cell::RefCell, collections::BTreeMap, net::Ipv4Addr, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  KeyspaceCodec, KvClient, KvError, PdClient, ReadMode, ScanReq, TiKvClient, TiKvTransport, TxnCfg,
};
use anydb_kv_proto::{
  errorpb, kvrpcpb, metapb,
  pdpb::{BatchScanRegionsRequest, GetStoreRequest},
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req, batch_resp},
};
use hio::{ErrorKind, IoError, IoResult, JoinHandle, Runtime, tcp::listen};
use hipstr::LocalHipStr;
use prost::Message;
use support::{H2Server, TestResult, encode, region, scan_resp, send_unary, store_resp};

type PairLi = Vec<(Vec<u8>, Vec<u8>)>;
type CommitMap = Rc<BTreeMap<Vec<u8>, Vec<u8>>>;
type RowInput<'a> = (&'a [u8], &'a [u8]);

#[derive(Default)]
struct BatchStats {
  frame_cmd_cnt_li: RefCell<Vec<usize>>,
  scan_start_li: RefCell<Vec<Vec<u8>>>,
}

fn normal_scan_reply(
  req: &kvrpcpb::ScanRequest,
  committed: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> kvrpcpb::ScanResponse {
  let mut pair_li = Vec::new();
  for (key, value) in committed.range(req.start_key.clone()..) {
    if key.as_slice() >= req.end_key.as_slice() {
      break;
    }
    if pair_li.len() >= req.limit as usize {
      break;
    }
    pair_li.push(kvrpcpb::KvPair {
      key: key.clone(),
      value: value.clone(),
      ..Default::default()
    });
  }
  kvrpcpb::ScanResponse {
    pair_li,
    ..Default::default()
  }
}

fn epoch_error_region(region_id: u64, packed_start: &[u8], packed_end: &[u8]) -> metapb::Region {
  metapb::Region {
    id: region_id,
    start_key: encode(packed_start),
    end_key: encode(packed_end),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 1,
      version: 2,
    }),
    peer_li: vec![metapb::Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    }],
    ..Default::default()
  }
}

async fn start_cluster(
  row_li: &[RowInput<'_>],
  bad_logical_key: Option<&[u8]>,
) -> Result<
  (
    KeyspaceCodec,
    TiKvClient,
    Rc<BatchStats>,
    Vec<JoinHandle<IoResult<()>>>,
  ),
  KvError,
> {
  let codec = KeyspaceCodec::new(KeyspaceId::new(7).expect("keyspace id"), "ks7");
  let packed_start = codec.pack_key(b"");
  let packed_end = codec.end_key().to_vec();
  let committed: CommitMap = Rc::new(
    row_li
      .iter()
      .map(|(key, value)| (codec.pack_key(key), value.to_vec()))
      .collect(),
  );
  let bad_start = bad_logical_key.map(|key| codec.pack_key(key));
  let stats = Rc::new(BatchStats::default());

  let pd_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
  let pd_addr = pd_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("pd address unavailable"))?;
  let store_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("store listener failed"))?;
  let store_addr = store_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("store address unavailable"))?
    .to_string();
  let boot_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("boot listener failed"))?;
  let boot_addr = boot_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("boot address unavailable"))?;

  let pd_region = region(10, encode(&packed_start), encode(&packed_end), 1);
  let pd_addr_str = store_addr.clone();
  let pd_task = hio::try_spawn_local(async move {
    let (stream, _) = pd_listener.accept().await?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let (id, raw) = srv.next_grpc_msg().await?;
    let scan = BatchScanRegionsRequest::decode(raw.as_slice())
      .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
    assert!(!scan.range_li.is_empty());
    send_unary(&mut srv, id, &scan_resp(vec![pd_region])).await?;
    let (id, raw) = srv.next_grpc_msg().await?;
    let _ =
      GetStoreRequest::decode(raw.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
    send_unary(&mut srv, id, &store_resp(&pd_addr_str)).await?;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

  let region_v2 = epoch_error_region(10, &packed_start, &packed_end);
  let store_task = {
    let committed = Rc::clone(&committed);
    let stats = Rc::clone(&stats);
    hio::try_spawn_local(async move {
      let (stream, _) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut head_sent = false;
      let mut bad_seen = false;
      while let Ok((stream_id, raw)) = srv.next_grpc_msg().await {
        let batch = BatchCommandsRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        if !head_sent {
          srv.send_head(stream_id, false).await?;
          head_sent = true;
        }
        stats
          .frame_cmd_cnt_li
          .borrow_mut()
          .push(batch.request_li.len());
        let mut req_id_li = Vec::with_capacity(batch.request_li.len());
        let mut resp_li = Vec::with_capacity(batch.request_li.len());
        for (req_id, req) in batch.request_id_li.into_iter().zip(batch.request_li) {
          req_id_li.push(req_id);
          let Some(batch_req::Cmd::Scan(scan_req)) = req.cmd else {
            continue;
          };
          stats
            .scan_start_li
            .borrow_mut()
            .push(scan_req.start_key.clone());
          let reply = if bad_start.as_deref() == Some(scan_req.start_key.as_slice()) && !bad_seen {
            bad_seen = true;
            kvrpcpb::ScanResponse {
              region_error: Some(Box::new(errorpb::Error {
                epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
                  current_region_li: vec![region_v2.clone()],
                })),
                ..Default::default()
              })),
              ..Default::default()
            }
          } else {
            normal_scan_reply(&scan_req, &committed)
          };
          resp_li.push(BatchResp {
            cmd: Some(batch_resp::Cmd::Scan(reply)),
          });
        }
        srv
          .send_msg(
            stream_id,
            &BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: req_id_li,
              ..Default::default()
            },
          )
          .await?;
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?
  };

  let boot_task = hio::try_spawn_local(async move {
    let (stream, _) = boot_listener.accept().await?;
    let (rx, tx) = stream.into_split();
    H2Server::new(rx, tx).handshake().await?;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("boot server spawn failed"))?;

  let boot_ch = GrpcChannel::connect("127.0.0.1", boot_addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("boot connect failed"))?;
  let pd_ch = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("pd connect failed"))?;
  let pd = Rc::new(PdClient::with_channel(
    pd_ch,
    9,
    format!("127.0.0.1:{}", pd_addr.port()),
  ));
  let transport = TiKvTransport::from_pd(pd, Rc::new(boot_ch), None);
  let client = transport.client_for(codec.clone());
  Ok((codec, client, stats, vec![pd_task, store_task, boot_task]))
}

#[test]
fn scan_multi_batches_ranges_per_store() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (_, client, stats, _task_li) = start_cluster(
      &[
        (b"a1", b"va1"),
        (b"a2", b"va2"),
        (b"b1", b"vb1"),
        (b"b2", b"vb2"),
        (b"c1", b"vc1"),
      ],
      None,
    )
    .await?;
    let txn = client
      .begin_txn_at(TxnCfg::new(), TimeoutBudget::empty(), 100)
      .await?;
    let range_li = vec![
      (b"b1".to_vec(), b"b2".to_vec()),
      (b"a".to_vec(), b"b".to_vec()),
      (b"a2".to_vec(), b"b1".to_vec()),
      (b"z".to_vec(), b"zz".to_vec()),
      (b"a".to_vec(), b"b".to_vec()),
    ];
    let out_li = txn.scan_multi(&range_li, 10).await?;
    let expected: Vec<PairLi> = vec![
      vec![(b"b1".to_vec(), b"vb1".to_vec())],
      vec![
        (b"a1".to_vec(), b"va1".to_vec()),
        (b"a2".to_vec(), b"va2".to_vec()),
      ],
      vec![(b"a2".to_vec(), b"va2".to_vec())],
      Vec::new(),
      vec![
        (b"a1".to_vec(), b"va1".to_vec()),
        (b"a2".to_vec(), b"va2".to_vec()),
      ],
    ];
    assert_eq!(out_li, expected);
    let frame_li = stats.frame_cmd_cnt_li.borrow();
    assert_eq!(frame_li.len(), 1, "same-store ranges share one frame");
    assert_eq!(frame_li[0], range_li.len());
    assert!(frame_li.len() < range_li.len());
    assert_eq!(stats.scan_start_li.borrow().len(), range_li.len());
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn scan_multi_isolates_region_error_retry() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (codec, client, stats, _task_li) = start_cluster(
      &[
        (b"a1", b"va1"),
        (b"a2", b"va2"),
        (b"b1", b"vb1"),
        (b"b2", b"vb2"),
        (b"c1", b"vc1"),
      ],
      Some(b"a"),
    )
    .await?;
    let txn = client
      .begin_txn_at(TxnCfg::new(), TimeoutBudget::empty(), 100)
      .await?;
    let range_li = vec![
      (b"b1".to_vec(), b"b2".to_vec()),
      (b"a".to_vec(), b"b".to_vec()),
      (b"c".to_vec(), b"d".to_vec()),
      (b"a2".to_vec(), b"b1".to_vec()),
    ];
    let out_li = txn.scan_multi(&range_li, 10).await?;
    let expected: Vec<PairLi> = vec![
      vec![(b"b1".to_vec(), b"vb1".to_vec())],
      vec![
        (b"a1".to_vec(), b"va1".to_vec()),
        (b"a2".to_vec(), b"va2".to_vec()),
      ],
      vec![(b"c1".to_vec(), b"vc1".to_vec())],
      vec![(b"a2".to_vec(), b"va2".to_vec())],
    ];
    assert_eq!(out_li, expected);
    let frame_li = stats.frame_cmd_cnt_li.borrow();
    assert_eq!(frame_li.len(), 2, "one batch frame plus one isolated retry");
    assert_eq!(frame_li[0], range_li.len());
    assert_eq!(frame_li[1], 1);
    assert!(frame_li.len() < range_li.len());
    let bad_start = codec.pack_key(b"a");
    let start_li = stats.scan_start_li.borrow();
    assert_eq!(start_li.len(), range_li.len() + 1);
    assert_eq!(
      start_li
        .iter()
        .filter(|start| start.as_slice() == bad_start.as_slice())
        .count(),
      2
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn scan_multi_backend_handles_empty_single_and_multi() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (_, client, stats, _task_li) = start_cluster(
      &[
        (b"a1", b"va1"),
        (b"a2", b"va2"),
        (b"b1", b"vb1"),
      ],
      None,
    )
    .await?;
    let mk_req = |begin: &[u8], end: &[u8]| ScanReq {
      begin: begin.to_vec(),
      end: end.to_vec(),
      limit: 10,
      ts: 100,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::default(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };

    // Empty request list returns immediately with zero RPCs.
    let empty_out = KvClient::scan_multi(&client, Vec::new()).await?;
    assert!(empty_out.is_empty());
    assert!(stats.frame_cmd_cnt_li.borrow().is_empty());

    // Single range delegates directly to single scan without panicking.
    let single_out = KvClient::scan_multi(&client, vec![mk_req(b"a", b"b")]).await?;
    assert_eq!(
      single_out,
      vec![vec![
        (b"a1".to_vec(), b"va1".to_vec()),
        (b"a2".to_vec(), b"va2".to_vec()),
      ]]
    );

    // Multi range preserves input order and length.
    let multi_out = KvClient::scan_multi(
      &client,
      vec![mk_req(b"b", b"c"), mk_req(b"a", b"b")],
    )
    .await?;
    assert_eq!(
      multi_out,
      vec![
        vec![(b"b1".to_vec(), b"vb1".to_vec())],
        vec![
          (b"a1".to_vec(), b"va1".to_vec()),
          (b"a2".to_vec(), b"va2".to_vec()),
        ],
      ]
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
