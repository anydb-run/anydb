//! r13k6: byte pages consume one bounded snapshot scan stream without
//! refetching the unconsumed tail of previously fetched large rows.

#[path = "support/batch_h2.rs"]
pub mod batch_h2;
pub mod support;

#[path = "r11k5_scan_budget_test/route.rs"]
mod route;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv::{KeyspaceCodec, KvClient, ReadMode, RetryCfg, ScanReq, TiKvClient};
use anydb_kv_proto::{
  errorpb,
  kvrpcpb::{self, KeyError, ScanResponse},
  metapb::Region,
  tikvpb::{BatchResp, batch_req, batch_resp},
};
use hio::Runtime;
use hipstr::LocalHipStr;
use prost::Message;

use route::{
  PdReply, PdRequest, pb_region, pd_region, single_region_client, spawn_route_pd,
};
use batch_h2::{MockBatchStore, ok_batch_resp, spawn_batch_store};

type TestResult = Result<(), Box<dyn Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

const PAGE_BYTE_MAX: usize = 256 * 1024;

#[derive(Clone, Debug)]
struct ScanPacket {
  region_id: u64,
  limit: u32,
  version: u64,
  row_cnt: usize,
  row_byte: usize,
  resp_byte: usize,
}

#[derive(Default)]
struct ScanLog {
  packet_li: RefCell<Vec<ScanPacket>>,
  peak_packet_byte: Cell<usize>,
  peak_page_byte: Cell<usize>,
  total_row_byte: Cell<usize>,
}

impl ScanLog {
  fn record(&self, packet: ScanPacket) {
    if packet.resp_byte > self.peak_packet_byte.get() {
      self.peak_packet_byte.set(packet.resp_byte);
    }
    self
      .total_row_byte
      .set(self.total_row_byte.get().saturating_add(packet.row_byte));
    self.packet_li.borrow_mut().push(packet);
  }

  fn records(&self) -> Vec<ScanPacket> {
    self.packet_li.borrow().clone()
  }
}

enum ScanReply {
  Pair(Vec<kvrpcpb::KvPair>),
  Conflict,
  Split(Vec<Region>),
}

fn test_codec(id: u32) -> KeyspaceCodec {
  KeyspaceCodec::new(
    KeyspaceId::new(id).expect("valid keyspace id"),
    &format!("ks_r13k6_{id}"),
  )
}

fn scan_req_at(begin: &[u8], end: &[u8], limit: u32, ts: u64) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r13k6"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn scan_req(begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
  scan_req_at(begin, end, limit, 10)
}

fn fast_retry_cfg(max_attempt: u32) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(5),
    max_attempt,
    jitter_pct: 0,
  }
}

fn scan_rows(dataset: &PairLi, scan: &kvrpcpb::ScanRequest) -> Vec<kvrpcpb::KvPair> {
  let mut rows: Vec<_> = dataset
    .iter()
    .filter(|(key, _)| {
      key.as_slice() >= scan.start_key.as_slice()
        && (scan.end_key.is_empty() || key.as_slice() < scan.end_key.as_slice())
    })
    .cloned()
    .collect();
  rows.sort_by(|left, right| left.0.cmp(&right.0));
  rows.truncate(scan.limit as usize);
  rows
    .into_iter()
    .map(|(key, value)| kvrpcpb::KvPair {
      key,
      value,
      ..kvrpcpb::KvPair::default()
    })
    .collect()
}

fn spawn_scan_store<F>(log: Rc<ScanLog>, handler: F) -> Result<MockBatchStore, Box<dyn Error>>
where
  F: Fn(&kvrpcpb::ScanRequest) -> ScanReply + 'static,
{
  let handler = Rc::new(handler);
  spawn_batch_store(Rc::new(move |_, req| {
    let log = Rc::clone(&log);
    let handler = Rc::clone(&handler);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      let resp = match handler(scan) {
        ScanReply::Pair(pair_li) => ScanResponse {
          pair_li,
          ..ScanResponse::default()
        },
        ScanReply::Conflict => ScanResponse {
          pair_li: vec![kvrpcpb::KvPair {
            error: Some(Box::new(KeyError {
              retryable: "conflict".into(),
              ..KeyError::default()
            })),
            ..kvrpcpb::KvPair::default()
          }],
          ..ScanResponse::default()
        },
        ScanReply::Split(current_region_li) => ScanResponse {
          region_error: Some(Box::new(errorpb::Error {
            epoch_not_match: Some(Box::new(errorpb::EpochNotMatch { current_region_li })),
            ..errorpb::Error::default()
          })),
          ..ScanResponse::default()
        },
      };
      let row_byte = resp
        .pair_li
        .iter()
        .map(|pair| pair.key.len().saturating_add(pair.value.len()))
        .sum();
      let resp_byte = resp.encoded_len();
      log.record(ScanPacket {
        region_id: scan.context.as_ref().map_or(0, |ctx| ctx.region_id),
        limit: scan.limit,
        version: scan.version,
        row_cnt: resp.pair_li.len(),
        row_byte,
        resp_byte,
      });
      BatchResp {
        cmd: Some(batch_resp::Cmd::Scan(resp)),
      }
    })
  }))
}

fn physical(codec: &KeyspaceCodec, logical: &PairLi) -> PairLi {
  logical
    .iter()
    .map(|(key, value)| (codec.pack_key(key), value.clone()))
    .collect()
}

fn dataset_row_byte(dataset: &PairLi) -> usize {
  dataset
    .iter()
    .map(|(key, value)| key.len().saturating_add(value.len()))
    .sum()
}

async fn collect_stream(
  client: &TiKvClient,
  req: ScanReq,
  page_max: usize,
  log: &ScanLog,
) -> Result<Vec<PairLi>, Box<dyn Error>> {
  let mut stream = client.scan_byte_stream(req, page_max);
  let mut page_li = Vec::new();
  loop {
    let page = client.scan_byte_stream_next(&mut stream).await?;
    if page.is_empty() {
      break;
    }
    let page_byte: usize = page
      .iter()
      .map(|(key, value)| key.len().saturating_add(value.len()))
      .sum();
    if page_byte > log.peak_page_byte.get() {
      log.peak_page_byte.set(page_byte);
    }
    assert!(
      page.len() == 1 || page_byte <= page_max,
      "ordinary page carried {page_byte} bytes over {page_max}"
    );
    page_li.push(page);
  }
  Ok(page_li)
}

fn flatten(page_li: Vec<PairLi>) -> PairLi {
  page_li.into_iter().flatten().collect()
}

#[test]
fn r13k6_large_values_transfer_once_across_byte_pages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(120);
    let row_byte = 200 * 1024;
    let logical: Rc<PairLi> = Rc::new(
      (0..8)
        .map(|idx| (format!("b{idx:03}").into_bytes(), vec![b'v'; row_byte]))
        .collect(),
    );
    let dataset = Rc::new(physical(&codec, &logical));
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset);
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      ScanReply::Pair(scan_rows(&serve_dataset, scan))
    })?;
    let (client, pd, store) = single_region_client(codec, store, 1_200).await?;

    let page_li = collect_stream(
      &client,
      scan_req(&[], &[], 1_024),
      PAGE_BYTE_MAX,
      &log,
    )
    .await?;
    assert_eq!(page_li.len(), logical.len(), "each large row owns one page");
    assert!(page_li.iter().all(|page| page.len() == 1));
    let out = flatten(page_li);
    assert_eq!(
      out,
      logical.iter().cloned().collect::<Vec<_>>(),
      "every row must be delivered once in order"
    );

    let packet_li = log.records();
    let fetched_rows: usize = packet_li.iter().map(|packet| packet.row_cnt).sum();
    assert_eq!(
      fetched_rows,
      logical.len(),
      "the server must send each large value once: {packet_li:?}"
    );
    assert_eq!(
      log.total_row_byte.get(),
      dataset_row_byte(&dataset),
      "received row bytes must match one copy of the dataset"
    );
    assert!(log.peak_page_byte.get() <= PAGE_BYTE_MAX);
    assert!(log.peak_packet_byte.get() >= log.total_row_byte.get());
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k6_mixed_rows_keep_small_batches_and_large_pages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(121);
    let mut logical: PairLi = (0..8)
      .map(|idx| (format!("a{idx:03}").into_bytes(), vec![b's'; 16]))
      .collect();
    logical.extend(
      (0..4).map(|idx| (format!("z{idx:03}").into_bytes(), vec![b'L'; 200 * 1024])),
    );
    let expected = logical.clone();
    let logical = Rc::new(logical);
    let dataset = Rc::new(physical(&codec, &logical));
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset);
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      ScanReply::Pair(scan_rows(&serve_dataset, scan))
    })?;
    let (client, pd, store) = single_region_client(codec, store, 1_210).await?;

    let page_li = collect_stream(
      &client,
      scan_req(&[], &[], 1_024),
      PAGE_BYTE_MAX,
      &log,
    )
    .await?;
    assert!(
      page_li[0].len() > 8,
      "leading narrow rows must batch with the next large row: {:?}",
      page_li[0].len()
    );
    let out = flatten(page_li);
    assert_eq!(out, expected, "mixed rows must preserve order without duplicates");
    let packet_li = log.records();
    let fetched_rows: usize = packet_li.iter().map(|packet| packet.row_cnt).sum();
    assert_eq!(fetched_rows, expected.len(), "mixed rows must be fetched once");
    assert_eq!(log.total_row_byte.get(), dataset_row_byte(&dataset));
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(122);
    let narrow: Rc<PairLi> = Rc::new(
      (0..1_000)
        .map(|idx| (format!("n{idx:06}").into_bytes(), vec![b'n'; 16]))
        .collect(),
    );
    let expected = Rc::clone(&narrow);
    let dataset = Rc::new(physical(&codec, &narrow));
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset);
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      ScanReply::Pair(scan_rows(&serve_dataset, scan))
    })?;
    let (client, pd, store) = single_region_client(codec, store, 1_220).await?;
    let page_li = collect_stream(
      &client,
      scan_req(&[], &[], 1_024),
      PAGE_BYTE_MAX,
      &log,
    )
    .await?;
    assert_eq!(page_li.len(), 1, "small rows fit one byte page");
    assert_eq!(flatten(page_li), *expected);
    let packet_li = log.records();
    assert!(
      packet_li.len() <= 1_000_usize.div_ceil(256),
      "small rows must still batch requests: {packet_li:?}"
    );
    assert!(
      packet_li.iter().all(|packet| packet.limit <= 256),
      "each stream request stays within the row batch cap: {packet_li:?}"
    );
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k6_truncated_page_cursor_resumes_without_skipping() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(123);
    let logical: Rc<PairLi> = Rc::new(
      (0..4)
        .map(|idx| (format!("c{idx:03}").into_bytes(), vec![b'c'; 600]))
        .collect(),
    );
    let dataset = Rc::new(physical(&codec, &logical));
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset);
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      ScanReply::Pair(scan_rows(&serve_dataset, scan))
    })?;
    let (client, pd, store) = single_region_client(codec, store, 1_230).await?;

    let page_li = collect_stream(&client, scan_req(&[], &[], 4), 1_000, &log).await?;
    assert_eq!(page_li.len(), 4, "one truncated page per row");
    let out = flatten(page_li);
    assert_eq!(out, *logical);

    let first = client
      .scan_byte(scan_req(&[], &[], 4), 1_000)
      .await?;
    assert_eq!(first.len(), 1);
    let mut cursor = first[0].0.clone();
    cursor.push(0);
    let second = client
      .scan_byte(scan_req(&cursor, &[], 4), 1_000)
      .await?;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].0, logical[1].0, "successor cursor must resume after the page");
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k6_split_retry_and_mid_stream_failure_resume_safely() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(124);
    let logical: Rc<PairLi> = Rc::new(
      (0..30)
        .map(|idx| (format!("m{idx:03}").into_bytes(), vec![b'r'; 256]))
        .collect(),
    );
    let dataset = Rc::new(physical(&codec, &logical));
    let mid = codec.pack_key(b"m015");
    let r1 = pd_region(1_241, &[], &mid, 1);
    let r2 = pd_region(1_242, &mid, &[], 1);
    let current_region_li = vec![
      pb_region(1_241, &[], &mid, 1),
      pb_region(1_242, &mid, &[], 1),
    ];
    let split_once = Rc::new(Cell::new(true));
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset);
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      if split_once.replace(false) {
        return ScanReply::Split(current_region_li.clone());
      }
      ScanReply::Pair(scan_rows(&serve_dataset, scan))
    })?;
    let mid_key = support::encode(&mid);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r1 = r1.clone();
        let r2 = r2.clone();
        let mid_key = mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            let reply = if req.region_key.as_slice() < mid_key.as_slice() {
              r1
            } else {
              r2
            };
            Box::pin(async move { PdReply::Region(Some(Box::new(reply))) })
          }
          PdRequest::Scan => Box::pin(async move { PdReply::Scan(vec![r1, r2]) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(3));
    let out = flatten(
      collect_stream(&client, scan_req(&[], &[], u32::MAX), PAGE_BYTE_MAX, &log).await?,
    );
    assert_eq!(out, *logical, "split retry must not drop or duplicate rows");
    let packet_li = log.records();
    let fetched_rows: usize = packet_li.iter().map(|packet| packet.row_cnt).sum();
    assert_eq!(fetched_rows, logical.len());
    assert!(
      packet_li.iter().any(|packet| packet.region_id == 1_241)
        && packet_li.iter().any(|packet| packet.region_id == 1_242),
      "stream must cross both regions: {packet_li:?}"
    );
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(125);
    let logical: Rc<PairLi> = Rc::new(
      (0..600)
        .map(|idx| (format!("f{idx:04}").into_bytes(), vec![b'f'; 100]))
        .collect(),
    );
    let dataset = Rc::new(physical(&codec, &logical));
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset);
    let request_cnt = Rc::new(Cell::new(0_u32));
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      let index = request_cnt.get().saturating_add(1);
      request_cnt.set(index);
      if index == 2 {
        return ScanReply::Conflict;
      }
      ScanReply::Pair(scan_rows(&serve_dataset, scan))
    })?;
    let (client, pd, store) = single_region_client(codec, store, 1_250).await?;
    let page_max = 40 * 1024;
    let mut stream = client.scan_byte_stream(scan_req(&[], &[], 1_024), page_max);
    let mut out = Vec::new();
    let mut saw_failure = false;
    loop {
      match client.scan_byte_stream_next(&mut stream).await {
        Ok(page) => {
          if page.is_empty() {
            break;
          }
          let page_byte: usize = page
            .iter()
            .map(|(key, value)| key.len().saturating_add(value.len()))
            .sum();
          assert!(page.len() == 1 || page_byte <= page_max);
          out.extend(page);
        }
        Err(_) => {
          saw_failure = true;
        }
      }
    }
    assert!(saw_failure, "the injected mid-stream failure must be observed");
    assert_eq!(
      out, *logical,
      "retry after a failed chunk must resume from the last safe cursor"
    );
    let successful_rows: usize = log
      .records()
      .iter()
      .map(|packet| packet.row_cnt)
      .sum::<usize>()
      .saturating_sub(1);
    assert_eq!(successful_rows, logical.len(), "failed response only carries the error row");
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k6_streams_isolate_snapshots_and_observe_overwrites() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(126);
    let old: Rc<PairLi> = Rc::new(
      (0..4)
        .map(|idx| (format!("s{idx:03}").into_bytes(), vec![b'o'; 600]))
        .collect(),
    );
    let new: Rc<PairLi> = Rc::new(vec![
      (b"s000".to_vec(), vec![b'n'; 600]),
      (b"s001".to_vec(), vec![b'n'; 600]),
      (b"s003".to_vec(), vec![b'n'; 600]),
      (b"s004".to_vec(), vec![b'x'; 600]),
    ]);
    let mut dataset_by_ts = BTreeMap::new();
    dataset_by_ts.insert(10_u64, physical(&codec, &old));
    dataset_by_ts.insert(11_u64, physical(&codec, &new));
    let dataset_by_ts = Rc::new(dataset_by_ts);
    let log = Rc::new(ScanLog::default());
    let serve_dataset = Rc::clone(&dataset_by_ts);
    let store = spawn_scan_store(Rc::clone(&log), move |scan| {
      let dataset = serve_dataset
        .get(&scan.version)
        .cloned()
        .unwrap_or_default();
      ScanReply::Pair(scan_rows(&dataset, scan))
    })?;
    let (client, pd, store) = single_region_client(codec, store, 1_260).await?;

    let mut old_stream =
      client.scan_byte_stream(scan_req_at(&[], &[], 1_024, 10), 1_000);
    let mut new_stream =
      client.scan_byte_stream(scan_req_at(&[], &[], 1_024, 11), 1_000);
    let old_first = client.scan_byte_stream_next(&mut old_stream).await?;
    let new_first = client.scan_byte_stream_next(&mut new_stream).await?;
    assert_eq!(old_first[0].1, vec![b'o'; 600]);
    assert_eq!(new_first[0].1, vec![b'n'; 600]);
    let mut old_out = old_first;
    let mut new_out = new_first;
    loop {
      let page = client.scan_byte_stream_next(&mut old_stream).await?;
      if page.is_empty() {
        break;
      }
      old_out.extend(page);
    }
    loop {
      let page = client.scan_byte_stream_next(&mut new_stream).await?;
      if page.is_empty() {
        break;
      }
      new_out.extend(page);
    }
    assert_eq!(old_out, *old, "old snapshot stream must stay isolated");
    assert_eq!(new_out, *new, "new snapshot stream must observe overwrites");
    let packet_li = log.records();
    assert!(
      packet_li.iter().all(|packet| packet.version == 10 || packet.version == 11),
      "streams must keep their own snapshot version: {packet_li:?}"
    );
    assert!(
      packet_li
        .iter()
        .filter(|packet| packet.version == 10)
        .map(|packet| packet.row_cnt)
        .sum::<usize>()
        == old.len(),
      "old snapshot rows must transfer once"
    );
    assert!(
      packet_li
        .iter()
        .filter(|packet| packet.version == 11)
        .map(|packet| packet.row_cnt)
        .sum::<usize>()
        == new.len(),
      "new snapshot rows must transfer once"
    );
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
