//! Wire compatibility checks for the checked-in protobuf structs.

use std::collections::BTreeMap;

use anydb_kv_proto::{
  cdcpb::{
    ChangeDataRequest, ClusterIdMismatch, Congested, Error, Event, KvApi, Register,
    change_data_request::Request, event,
  },
  errorpb::{self, IncompatibleRequestReason},
  keyspacepb::{KeyspaceMeta, KeyspaceState},
  kvrpcpb::{
    ApiVersion, Context, ExecDetailLite, GetRequest, GetResponse, KeyError, LockInfo,
    LockUpgradeConflict, LockUpgradeConflictReason, Mutation, Op, PessimisticLockRequest,
    ScanLockRequest, ScanLockResponse, SharedLockLost, TxnProtocolVersion,
  },
  metapb::{Peer, RegionEpoch},
  path::{pd::ADVANCE_GC_SAFE_POINT, tikv::KV_SCAN_LOCK},
  pdpb::{
    AdvanceGcSafePointRequest, AdvanceGcSafePointResponse, KeyspaceScope, RequestHeader,
    ResponseHeader,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
  tipb::{
    AnalyzeColumnsReq, AnalyzeIndexReq, AnalyzeReq, AnalyzeType, ByItem, ColumnInfo, DagRequest,
    TopN,
  },
};
use prost::{Message, bytes::Bytes};

/// Mirror of the `Context` fields whose tags are easy to get wrong.
#[derive(Clone, PartialEq, prost::Message)]
struct ContextTag {
  #[prost(uint64, tag = "14")]
  max_execution_duration_ms: u64,
  #[prost(int32, tag = "21")]
  api_version: i32,
  #[prost(uint32, tag = "32")]
  keyspace_id: u32,
  #[prost(uint32, tag = "39")]
  txn_protocol_version: u32,
}

/// Mirror of the `TopN.partition_by` field.
#[derive(Clone, PartialEq, prost::Message)]
struct TopNTag {
  #[prost(message, repeated, tag = "4")]
  partition_by_li: Vec<ByItem>,
}

/// Mirror of `ChangeDataRequest.kv_api`.
#[derive(Clone, PartialEq, prost::Message)]
struct CdcTag {
  #[prost(int32, tag = "11")]
  kv_api: i32,
  #[prost(message, optional, tag = "9")]
  register: Option<Register>,
}

/// Mirror of the upstream `cdcpb.Event.event` oneof tags.
#[derive(Clone, PartialEq, prost::Message)]
struct EventTag {
  #[prost(uint64, tag = "1")]
  region_id: u64,
  #[prost(message, optional, tag = "5")]
  error: Option<ErrorTag>,
}

/// Mirror of the upstream `cdcpb.Error` field numbers.
#[derive(Clone, PartialEq, prost::Message)]
struct ErrorTag {
  #[prost(message, optional, tag = "6")]
  cluster_id_mismatch: Option<ClusterIdMismatch>,
  #[prost(message, optional, tag = "8")]
  congested: Option<Congested>,
}

/// Mirror of the upstream `tipb.AnalyzeReq` tags.
#[derive(Clone, PartialEq, prost::Message)]
struct AnalyzeReqTag {
  #[prost(enumeration = "AnalyzeType", tag = "1")]
  tp: i32,
  #[prost(uint64, tag = "2")]
  start_ts_fallback: u64,
  #[prost(uint64, tag = "3")]
  flag: u64,
  #[prost(int64, tag = "4")]
  time_zone_offset: i64,
  #[prost(message, optional, tag = "5")]
  idx_req: Option<AnalyzeIndexReq>,
  #[prost(message, optional, tag = "6")]
  col_req: Option<AnalyzeColumnsReq>,
}

/// Mirror of the upstream `tipb.AnalyzeColumnsReq` tags.
#[derive(Clone, PartialEq, prost::Message)]
struct AnalyzeColumnsTag {
  #[prost(int64, tag = "1")]
  bucket_size: i64,
  #[prost(int64, tag = "2")]
  sample_size: i64,
  #[prost(int64, tag = "3")]
  sketch_size: i64,
  #[prost(message, repeated, tag = "4")]
  column_info_li: Vec<ColumnInfo>,
  #[prost(int32, optional, tag = "5")]
  cmsketch_depth: Option<i32>,
  #[prost(int32, optional, tag = "6")]
  cmsketch_width: Option<i32>,
  #[prost(int64, repeated, tag = "7")]
  primary_column_id_li: Vec<i64>,
  #[prost(int32, optional, tag = "8")]
  version: Option<i32>,
  #[prost(int64, repeated, tag = "9")]
  primary_prefix_column_id_li: Vec<i64>,
  #[prost(double, optional, tag = "11")]
  sample_rate: Option<f64>,
}

/// Mirror of the upstream `tipb.AnalyzeIndexReq` tags.
#[derive(Clone, PartialEq, prost::Message)]
struct AnalyzeIndexTag {
  #[prost(int64, tag = "1")]
  bucket_size: i64,
  #[prost(int32, tag = "2")]
  num_column: i32,
  #[prost(int32, optional, tag = "3")]
  cmsketch_depth: Option<i32>,
  #[prost(int32, optional, tag = "4")]
  cmsketch_width: Option<i32>,
  #[prost(int64, tag = "5")]
  sample_size: i64,
  #[prost(int64, tag = "6")]
  sketch_size: i64,
  #[prost(int32, optional, tag = "7")]
  top_n_size: Option<i32>,
  #[prost(int32, optional, tag = "8")]
  version: Option<i32>,
}

/// Mirror verifying that zero-valued proto2 optionals still hit the wire.
#[derive(Clone, PartialEq, prost::Message)]
struct DagOptionalTag {
  #[prost(int64, optional, tag = "3")]
  time_zone_offset: Option<i64>,
  #[prost(uint64, optional, tag = "7")]
  max_warning_count: Option<u64>,
  #[prost(uint64, optional, tag = "9")]
  sql_mode: Option<u64>,
  #[prost(uint32, optional, tag = "19")]
  div_precision_increment: Option<u32>,
}

#[test]
fn context_tag_round_trip() -> Result<(), prost::DecodeError> {
  let ctx = Context {
    max_execution_duration_ms: 4321,
    api_version: ApiVersion::V2 as i32,
    keyspace_id: 42,
    txn_protocol_version: 2,
    ..Context::default()
  };
  let raw = ctx.encode_to_vec();
  let tag = ContextTag::decode(raw.as_slice())?;
  assert_eq!(tag.max_execution_duration_ms, 4321);
  assert_eq!(tag.api_version, ApiVersion::V2 as i32);
  assert_eq!(tag.keyspace_id, 42);
  assert_eq!(tag.txn_protocol_version, 2);

  let back = Context::decode(tag.encode_to_vec().as_slice())?;
  assert_eq!(back.max_execution_duration_ms, 4321);
  assert_eq!(back.api_version, ApiVersion::V2 as i32);
  assert_eq!(back.keyspace_id, 42);
  assert_eq!(back.txn_protocol_version, 2);
  Ok(())
}

#[test]
fn keyspace_meta_round_trip() -> Result<(), prost::DecodeError> {
  let mut config = BTreeMap::new();
  config.insert("gc_ttl".to_string(), "3600".to_string());
  let meta = KeyspaceMeta {
    id: Some(7),
    name: "org".to_string(),
    state: KeyspaceState::Enabled as i32,
    created_at: 11,
    state_changed_at: 12,
    config,
  };
  let back = KeyspaceMeta::decode(meta.encode_to_vec().as_slice())?;
  assert_eq!(back, meta);
  Ok(())
}

#[test]
fn top_n_partition_by_tag() -> Result<(), prost::DecodeError> {
  let top = TopN {
    partition_by_li: vec![ByItem {
      desc: true,
      ..ByItem::default()
    }],
    limit: 9,
    ..TopN::default()
  };
  let tag = TopNTag::decode(top.encode_to_vec().as_slice())?;
  assert_eq!(tag.partition_by_li.len(), 1);
  assert!(tag.partition_by_li[0].desc);
  Ok(())
}

#[test]
fn cdc_kv_api_tag() -> Result<(), prost::DecodeError> {
  let req = ChangeDataRequest {
    kv_api: KvApi::TxnKv as i32,
    request: Some(Request::Register(Register {})),
    ..ChangeDataRequest::default()
  };
  let tag = CdcTag::decode(req.encode_to_vec().as_slice())?;
  assert_eq!(tag.kv_api, KvApi::TxnKv as i32);
  assert!(tag.register.is_some());
  Ok(())
}

#[test]
fn cdc_event_error_uses_tag_five() -> Result<(), String> {
  let event = Event {
    region_id: 9,
    index: 3,
    request_id: 4,
    body: Some(event::Body::Error(Box::new(Error {
      cluster_id_mismatch: Some(Box::new(ClusterIdMismatch {
        current: 1,
        request: 2,
      })),
      congested: Some(Box::new(Congested { region_id: 9 })),
      ..Error::default()
    }))),
  };
  let tag =
    EventTag::decode(event.encode_to_vec().as_slice()).map_err(|error| error.to_string())?;
  assert_eq!(tag.region_id, 9);
  let error = tag.error.as_ref().ok_or("missing tag 5")?;
  assert_eq!(
    error.cluster_id_mismatch,
    Some(ClusterIdMismatch {
      current: 1,
      request: 2
    })
  );
  assert_eq!(error.congested, Some(Congested { region_id: 9 }));
  Ok(())
}

#[test]
fn analyze_type_discriminant_match_upstream() {
  assert_eq!(AnalyzeType::TypeIndex as i32, 0);
  assert_eq!(AnalyzeType::TypeColumn as i32, 1);
  assert_eq!(AnalyzeType::TypeCommonHandle as i32, 2);
  assert_eq!(AnalyzeType::TypeSampleIndex as i32, 3);
  assert_eq!(AnalyzeType::TypeMixed as i32, 4);
  assert_eq!(AnalyzeType::TypeFullSampling as i32, 5);
}

#[test]
fn analyze_request_tag_round_trip() -> Result<(), prost::DecodeError> {
  let col = AnalyzeColumnsReq {
    bucket_size: 256,
    sample_size: 10_000,
    sketch_size: 1024,
    cmsketch_depth: Some(5),
    cmsketch_width: Some(2048),
    primary_column_id_li: vec![1],
    version: Some(2),
    primary_prefix_column_id_li: vec![7],
    sample_rate: Some(0.5),
    ..AnalyzeColumnsReq::default()
  };
  let idx = AnalyzeIndexReq {
    bucket_size: 128,
    num_column: 3,
    cmsketch_depth: Some(4),
    cmsketch_width: Some(1024),
    sample_size: 500,
    sketch_size: 512,
    top_n_size: Some(20),
    version: Some(2),
  };
  let req = AnalyzeReq {
    tp: AnalyzeType::TypeMixed as i32,
    start_ts_fallback: 88,
    flag: 9,
    time_zone_offset: -3600,
    idx_req: Some(Box::new(idx.clone())),
    col_req: Some(Box::new(col.clone())),
  };
  let tag = AnalyzeReqTag::decode(req.encode_to_vec().as_slice())?;
  assert_eq!(tag.tp, AnalyzeType::TypeMixed as i32);
  assert_eq!(tag.start_ts_fallback, 88);
  assert_eq!(tag.flag, 9);
  assert_eq!(tag.time_zone_offset, -3600);
  assert_eq!(tag.idx_req, Some(idx.clone()));
  assert_eq!(tag.col_req, Some(col.clone()));

  let col_tag = AnalyzeColumnsTag::decode(col.encode_to_vec().as_slice())?;
  assert_eq!(col_tag.bucket_size, 256);
  assert_eq!(col_tag.sample_size, 10_000);
  assert_eq!(col_tag.sketch_size, 1024);
  assert_eq!(col_tag.cmsketch_depth, Some(5));
  assert_eq!(col_tag.cmsketch_width, Some(2048));
  assert_eq!(col_tag.primary_column_id_li, vec![1]);
  assert_eq!(col_tag.version, Some(2));
  assert_eq!(col_tag.primary_prefix_column_id_li, vec![7]);
  assert_eq!(col_tag.sample_rate, Some(0.5));

  let idx_tag = AnalyzeIndexTag::decode(idx.encode_to_vec().as_slice())?;
  assert_eq!(idx_tag.bucket_size, 128);
  assert_eq!(idx_tag.num_column, 3);
  assert_eq!(idx_tag.cmsketch_depth, Some(4));
  assert_eq!(idx_tag.cmsketch_width, Some(1024));
  assert_eq!(idx_tag.sample_size, 500);
  assert_eq!(idx_tag.sketch_size, 512);
  assert_eq!(idx_tag.top_n_size, Some(20));
  assert_eq!(idx_tag.version, Some(2));
  Ok(())
}

#[test]
fn dag_request_encodes_zero_valued_proto2_optional() -> Result<(), prost::DecodeError> {
  let zeroed = DagRequest {
    time_zone_offset: Some(0),
    max_warning_count: Some(0),
    sql_mode: Some(0),
    div_precision_increment: Some(0),
    ..DagRequest::default()
  };
  let tag = DagOptionalTag::decode(zeroed.encode_to_vec().as_slice())?;
  assert_eq!(tag.time_zone_offset, Some(0));
  assert_eq!(tag.max_warning_count, Some(0));
  assert_eq!(tag.sql_mode, Some(0));
  assert_eq!(tag.div_precision_increment, Some(0));

  let absent = DagRequest::default();
  let tag = DagOptionalTag::decode(absent.encode_to_vec().as_slice())?;
  assert_eq!(tag.time_zone_offset, None);
  assert_eq!(tag.max_warning_count, None);
  assert_eq!(tag.sql_mode, None);
  assert_eq!(tag.div_precision_increment, None);
  Ok(())
}

#[test]
fn key_error_shared_lock_and_message_tag_round_trip() -> Result<(), prost::DecodeError> {
  let shared = LockInfo {
    key: b"shared".to_vec(),
    ..LockInfo::default()
  };
  let error = KeyError {
    locked: Some(Box::new(LockInfo {
      key: b"primary".to_vec(),
      shared_lock_li: vec![shared],
      ..LockInfo::default()
    })),
    retryable: "retry later".to_string(),
    abort: "abort now".to_string(),
    ..KeyError::default()
  };
  let back = KeyError::decode(error.encode_to_vec().as_slice())?;
  assert_eq!(back, error);
  Ok(())
}

#[test]
fn keyspace_meta_zero_id_hits_the_wire() -> Result<(), prost::DecodeError> {
  let meta = KeyspaceMeta {
    id: Some(0),
    ..KeyspaceMeta::default()
  };
  let raw = meta.encode_to_vec();
  let back = KeyspaceMeta::decode(raw.as_slice())?;
  assert_eq!(back.id, Some(0));
  Ok(())
}

#[test]
fn keyspace_scope_zero_id_hits_the_wire() -> Result<(), prost::DecodeError> {
  let scope = KeyspaceScope {
    keyspace_id: Some(0),
  };
  let raw = scope.encode_to_vec();
  let back = KeyspaceScope::decode(raw.as_slice())?;
  assert_eq!(back.keyspace_id, Some(0));
  Ok(())
}

#[test]
fn shared_lock_opcodes_match_the_upstream_registry() {
  assert_eq!(Op::SharedLock as i32, 7);
  assert_eq!(Op::SharedPessimisticLock as i32, 8);
  assert_eq!(TxnProtocolVersion::SharedLock as u32, 2);
}

#[test]
fn shared_lock_operation_and_protocol_version_round_trip() -> Result<(), prost::DecodeError> {
  let request = PessimisticLockRequest {
    context: Some(Context {
      txn_protocol_version: TxnProtocolVersion::SharedLock as u32,
      ..Context::default()
    }),
    mutation_li: vec![Mutation {
      op: Op::SharedPessimisticLock as i32,
      key: b"shared".to_vec(),
      ..Mutation::default()
    }],
    ..PessimisticLockRequest::default()
  };
  let back = PessimisticLockRequest::decode(request.encode_to_vec().as_slice())?;
  assert_eq!(
    back.context.expect("context").txn_protocol_version,
    TxnProtocolVersion::SharedLock as u32
  );
  assert_eq!(back.mutation_li[0].op, Op::SharedPessimisticLock as i32);
  Ok(())
}

#[test]
fn incompatible_request_round_trip() -> Result<(), prost::DecodeError> {
  let error = errorpb::Error {
    message: "rejected".to_string(),
    incompatible_request: Some(Box::new(errorpb::IncompatibleRequest {
      reason: IncompatibleRequestReason::TxnProtocolVersionOutOfRange as i32,
      message: "unsupported".to_string(),
      provided_txn_protocol_version: 2,
      min_compatible_txn_protocol_version: 0,
      max_compatible_txn_protocol_version: 1,
    })),
    ..errorpb::Error::default()
  };
  let back = errorpb::Error::decode(error.encode_to_vec().as_slice())?;
  let incompatible = back.incompatible_request.expect("incompatible request");
  assert_eq!(
    incompatible.reason,
    IncompatibleRequestReason::TxnProtocolVersionOutOfRange as i32
  );
  assert_eq!(incompatible.provided_txn_protocol_version, 2);
  assert_eq!(incompatible.max_compatible_txn_protocol_version, 1);
  Ok(())
}

#[test]
fn shared_lock_key_errors_round_trip() -> Result<(), prost::DecodeError> {
  let upgrade = KeyError {
    lock_upgrade_conflict: Some(Box::new(LockUpgradeConflict {
      key: b"k".to_vec(),
      start_ts: 7,
      owner_start_ts: 9,
      reason: LockUpgradeConflictReason::SecondUpgrader as i32,
    })),
    ..KeyError::default()
  };
  let back = KeyError::decode(upgrade.encode_to_vec().as_slice())?;
  let conflict = back.lock_upgrade_conflict.expect("upgrade conflict");
  assert_eq!(conflict.owner_start_ts, 9);
  assert_eq!(
    conflict.reason,
    LockUpgradeConflictReason::SecondUpgrader as i32
  );

  let lost = KeyError {
    shared_lock_lost: Some(Box::new(SharedLockLost {
      key: b"k".to_vec(),
      start_ts: 11,
    })),
    ..KeyError::default()
  };
  let back = KeyError::decode(lost.encode_to_vec().as_slice())?;
  assert_eq!(back.shared_lock_lost.expect("lost lock").start_ts, 11);
  Ok(())
}

#[derive(Clone, PartialEq, prost::Message)]
struct ScanLockReqTag {
  #[prost(message, optional, tag = "1")]
  context: Option<Context>,
  #[prost(uint64, tag = "2")]
  max_version: u64,
  #[prost(bytes = "vec", tag = "3")]
  start_key: Vec<u8>,
  #[prost(uint32, tag = "4")]
  limit: u32,
  #[prost(bytes = "vec", tag = "5")]
  end_key: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ScanLockRespTag {
  #[prost(message, optional, boxed, tag = "1")]
  region_error: Option<Box<errorpb::Error>>,
  #[prost(message, optional, boxed, tag = "2")]
  error: Option<Box<KeyError>>,
  #[prost(message, repeated, tag = "3")]
  lock_li: Vec<LockInfo>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct BatchReqScanLockTag {
  #[prost(message, optional, tag = "9")]
  scan_lock: Option<ScanLockRequest>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct BatchRespScanLockTag {
  #[prost(message, optional, tag = "9")]
  scan_lock: Option<ScanLockResponse>,
}

#[test]
fn scan_lock_wire_tags_and_path_match_kvproto() -> Result<(), prost::DecodeError> {
  assert_eq!(KV_SCAN_LOCK, "/tikvpb.Tikv/KvScanLock");
  let req = ScanLockRequest {
    context: Some(Context {
      region_id: 17,
      keyspace_id: 9,
      ..Context::default()
    }),
    max_version: 149,
    start_key: b"x\x00\x00\x09a".to_vec(),
    limit: 64,
    end_key: b"x\x00\x00\x09z".to_vec(),
  };
  let req_tag = ScanLockReqTag::decode(req.encode_to_vec().as_slice())?;
  assert_eq!(req_tag.max_version, 149);
  assert_eq!(req_tag.start_key, req.start_key);
  assert_eq!(req_tag.limit, 64);
  assert_eq!(req_tag.end_key, req.end_key);
  assert_eq!(req_tag.context.as_ref().map(|ctx| ctx.keyspace_id), Some(9));

  let resp = ScanLockResponse {
    region_error: None,
    error: None,
    lock_li: vec![LockInfo {
      key: b"x\x00\x00\x09b".to_vec(),
      lock_version: 120,
      primary_lock: b"x\x00\x00\x09a".to_vec(),
      lock_ttl: 3_000,
      ..LockInfo::default()
    }],
  };
  let resp_tag = ScanLockRespTag::decode(resp.encode_to_vec().as_slice())?;
  assert_eq!(resp_tag.lock_li.len(), 1);
  assert_eq!(resp_tag.lock_li[0].lock_version, 120);

  let batch_req = BatchReq {
    cmd: Some(batch_req::Cmd::ScanLock(req.clone())),
  };
  let batch_req_tag = BatchReqScanLockTag::decode(batch_req.encode_to_vec().as_slice())?;
  assert_eq!(batch_req_tag.scan_lock, Some(req));

  let batch_resp = BatchResp {
    cmd: Some(batch_resp::Cmd::ScanLock(resp.clone())),
  };
  let batch_resp_tag = BatchRespScanLockTag::decode(batch_resp.encode_to_vec().as_slice())?;
  assert_eq!(batch_resp_tag.scan_lock, Some(resp));
  Ok(())
}

#[derive(Clone, PartialEq, prost::Message)]
struct AdvanceGcReqTag {
  #[prost(message, optional, tag = "1")]
  header: Option<RequestHeader>,
  #[prost(message, optional, tag = "2")]
  keyspace_scope: Option<KeyspaceScope>,
  #[prost(uint64, tag = "3")]
  target: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct AdvanceGcRespTag {
  #[prost(message, optional, tag = "1")]
  header: Option<ResponseHeader>,
  #[prost(uint64, tag = "2")]
  old_gc_safe_point: u64,
  #[prost(uint64, tag = "3")]
  new_gc_safe_point: u64,
}

#[test]
fn advance_gc_safe_point_wire_tags_and_path_match_kvproto() -> Result<(), prost::DecodeError> {
  assert_eq!(ADVANCE_GC_SAFE_POINT, "/pdpb.PD/AdvanceGCSafePoint");
  let req = AdvanceGcSafePointRequest {
    header: Some(RequestHeader {
      cluster_id: 9,
      sender_id: 1,
      caller_id: "anydb".to_owned(),
      caller_component: String::new(),
    }),
    keyspace_scope: Some(KeyspaceScope {
      keyspace_id: Some(7),
    }),
    target: 512,
  };
  let req_tag = AdvanceGcReqTag::decode(req.encode_to_vec().as_slice())?;
  assert_eq!(req_tag.header.as_ref().map(|h| h.cluster_id), Some(9));
  assert_eq!(
    req_tag.keyspace_scope.as_ref().and_then(|s| s.keyspace_id),
    Some(7)
  );
  assert_eq!(req_tag.target, 512);

  let resp = AdvanceGcSafePointResponse {
    header: Some(ResponseHeader {
      cluster_id: 9,
      error: None,
    }),
    old_gc_safe_point: 256,
    new_gc_safe_point: 512,
  };
  let resp_tag = AdvanceGcRespTag::decode(resp.encode_to_vec().as_slice())?;
  assert_eq!(resp_tag.header.as_ref().map(|h| h.cluster_id), Some(9));
  assert_eq!(resp_tag.old_gc_safe_point, 256);
  assert_eq!(resp_tag.new_gc_safe_point, 512);
  Ok(())
}

#[test]
fn preencoded_get_context_matches_message_encoding() -> Result<(), prost::DecodeError> {
  let context = Context {
    region_id: 9,
    region_epoch: Some(RegionEpoch {
      conf_ver: 2,
      version: 7,
    }),
    peer: Some(Peer {
      store_id: 5,
      ..Peer::default()
    }),
    max_execution_duration_ms: 4321,
    api_version: ApiVersion::V2 as i32,
    keyspace_id: 42,
    request_source: "external".to_owned(),
    ..Context::default()
  };
  let base_context = Context {
    max_execution_duration_ms: 0,
    ..context.clone()
  };
  let wire = base_context.encode_to_vec();
  let preencoded = GetRequest {
    context: None,
    preencoded_context: Some(Bytes::from(wire)),
    preencoded_max_execution_duration_ms: 4321,
    key: b"row".to_vec(),
    version: 17,
  };
  let plain = GetRequest {
    context: Some(context.clone()),
    key: b"row".to_vec(),
    version: 17,
    preencoded_context: None,
    preencoded_max_execution_duration_ms: 0,
  };
  assert_eq!(preencoded.encoded_len(), plain.encoded_len());
  assert_eq!(
    preencoded.encode_to_vec().len(),
    plain.encode_to_vec().len()
  );

  let decoded = GetRequest::decode(preencoded.encode_to_vec().as_slice())?;
  assert_eq!(decoded.context, Some(context.clone()));
  assert_eq!(decoded.key, b"row");
  assert_eq!(decoded.version, 17);
  assert!(decoded.preencoded_context.is_none());

  let base_wire = base_context.encode_to_vec();
  let cached_zero = GetRequest {
    context: None,
    preencoded_context: Some(Bytes::from(base_wire)),
    preencoded_max_execution_duration_ms: 0,
    key: b"row".to_vec(),
    version: 17,
  };
  let plain_zero = GetRequest {
    context: Some(base_context),
    key: b"row".to_vec(),
    version: 17,
    preencoded_context: None,
    preencoded_max_execution_duration_ms: 0,
  };
  assert_eq!(cached_zero.encoded_len(), plain_zero.encoded_len());
  assert_eq!(cached_zero.encode_to_vec(), plain_zero.encode_to_vec());
  Ok(())
}

/// Mirror of the upstream `ScanDetailV2` fields consumed by point reads.
#[derive(Clone, PartialEq, prost::Message)]
struct ScanDetailWire {
  #[prost(uint64, tag = "1")]
  processed_version: u64,
  #[prost(uint64, tag = "2")]
  total_version: u64,
  #[prost(uint64, tag = "8")]
  processed_version_size: u64,
}

/// Mirror of `ExecDetailsV2` including unconsumed sub-messages.
#[derive(Clone, PartialEq, prost::Message)]
struct ExecDetailsWire {
  #[prost(message, optional, tag = "2")]
  scan_detail_v2: Option<ScanDetailWire>,
  #[prost(message, optional, tag = "3")]
  write_detail: Option<time_detail_wire::Nested>,
  #[prost(message, optional, tag = "4")]
  time_detail_v2: Option<time_detail_wire::Nested>,
  #[prost(bytes = "vec", tag = "5")]
  ru_v2: Vec<u8>,
}

/// Nested placeholders for sub-messages the point-read path skips.
mod time_detail_wire {
  /// Opaque nested message payload.
  #[derive(Clone, PartialEq, prost::Message)]
  pub struct Nested {
    /// Arbitrary counter so the payload is non-empty.
    #[prost(uint64, tag = "1")]
    pub value: u64,
  }
}

/// Mirror of the upstream `GetResponse` envelope.
#[derive(Clone, PartialEq, prost::Message)]
struct GetResponseWire {
  #[prost(bytes = "vec", tag = "3")]
  value: Vec<u8>,
  #[prost(bool, tag = "4")]
  not_found: bool,
  #[prost(message, optional, tag = "6")]
  exec_detail_v2: Option<ExecDetailsWire>,
}

#[test]
fn get_response_lite_skips_unconsumed_execution_details() -> Result<(), prost::DecodeError> {
  let wire = GetResponseWire {
    value: b"value".to_vec(),
    not_found: false,
    exec_detail_v2: Some(ExecDetailsWire {
      scan_detail_v2: Some(ScanDetailWire {
        processed_version: 11,
        total_version: 13,
        processed_version_size: 512,
      }),
      write_detail: Some(time_detail_wire::Nested { value: 1 }),
      time_detail_v2: Some(time_detail_wire::Nested { value: 2 }),
      ru_v2: vec![0xff; 32],
    }),
  };
  let decoded = GetResponse::decode(wire.encode_to_vec().as_slice())?;
  assert_eq!(decoded.value, b"value");
  assert!(!decoded.not_found);
  assert_eq!(
    decoded.exec_detail_v2,
    Some(ExecDetailLite {
      processed_version: 11,
      processed_version_size: 512,
      has_scan_detail: true,
    })
  );

  let detail_less = GetResponseWire {
    value: b"none".to_vec(),
    not_found: true,
    exec_detail_v2: None,
  };
  let decoded = GetResponse::decode(detail_less.encode_to_vec().as_slice())?;
  assert!(decoded.not_found);
  assert_eq!(decoded.exec_detail_v2, None);
  Ok(())
}
