//! Wire compatibility checks for the checked-in protobuf structs.

use std::collections::BTreeMap;

use anydb_kv_proto::{
  cdcpb::{ChangeDataRequest, KvApi, Register, change_data_request::Request},
  keyspacepb::{KeyspaceMeta, KeyspaceState},
  kvrpcpb::{ApiVersion, Context},
  path,
  tipb::{ByItem, TopN},
};
use prost::Message;

/// Mirror of the `Context` fields whose tags are easy to get wrong.
#[derive(Clone, PartialEq, prost::Message)]
struct ContextTag {
  #[prost(uint64, tag = "14")]
  max_execution_duration_ms: u64,
  #[prost(int32, tag = "21")]
  api_version: i32,
  #[prost(uint32, tag = "32")]
  keyspace_id: u32,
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

#[test]
fn context_tag_round_trip() -> Result<(), prost::DecodeError> {
  let ctx = Context {
    max_execution_duration_ms: 4321,
    api_version: ApiVersion::V2 as i32,
    keyspace_id: 42,
    ..Context::default()
  };
  let raw = ctx.encode_to_vec();
  let tag = ContextTag::decode(raw.as_slice())?;
  assert_eq!(tag.max_execution_duration_ms, 4321);
  assert_eq!(tag.api_version, ApiVersion::V2 as i32);
  assert_eq!(tag.keyspace_id, 42);

  let back = Context::decode(tag.encode_to_vec().as_slice())?;
  assert_eq!(back.max_execution_duration_ms, 4321);
  assert_eq!(back.api_version, ApiVersion::V2 as i32);
  assert_eq!(back.keyspace_id, 42);
  Ok(())
}

#[test]
fn grpc_path_is_byte_exact() {
  assert_eq!(
    path::tikv::KV_PESSIMISTIC_ROLLBACK,
    "/tikvpb.Tikv/KVPessimisticRollback"
  );
  assert_eq!(
    path::keyspace::LOAD_KEYSPACE,
    "/keyspacepb.Keyspace/LoadKeyspace"
  );
  assert_eq!(
    path::pd::UPDATE_SERVICE_SAFE_POINT_V2,
    "/pdpb.PD/UpdateServiceSafePointV2"
  );
  assert_eq!(path::cdc::EVENT_FEED_V2, "/cdcpb.ChangeData/EventFeedV2");
  assert_eq!(path::tikv::BATCH_COMMANDS, "/tikvpb.Tikv/BatchCommands");
}

#[test]
fn keyspace_meta_round_trip() -> Result<(), prost::DecodeError> {
  let mut config = BTreeMap::new();
  config.insert("gc_ttl".to_string(), "3600".to_string());
  let meta = KeyspaceMeta {
    id: 7,
    name: "tenant".to_string(),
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
