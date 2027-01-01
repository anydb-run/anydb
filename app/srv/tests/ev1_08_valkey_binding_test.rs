#![cfg(all(feature = "role-sql", feature = "worker_workerd"))]

use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_tenant::{AuthSession, CapMask, TenantPlaneSpi, TriggerCtx, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_spi_worker::{
  FnPath, ValkeyBindingSpec, ValkeyCmd, ValkeyHost, ValkeyValue, WorkerBundle, WorkerErr,
  WorkerQuota, WorkerResult,
};
use anydb_srv::worker_host::{GenericWorkerHost, HostOpGate, ServerWorkerHost};
use anydb_tenant::TenantPlane;
use hio::Runtime;

const MAX_VALKEY_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const TAG_NULL: u8 = 0;
const TAG_BOOL_FALSE: u8 = 1;
const TAG_BOOL_TRUE: u8 = 2;
const TAG_INT: u8 = 3;
const TAG_DOUBLE: u8 = 4;
const TAG_SIMPLE: u8 = 5;
const TAG_BULK: u8 = 6;
const TAG_ERROR: u8 = 7;
const TAG_ARRAY: u8 = 8;
const TAG_MAP: u8 = 9;
const TAG_NULL_ARRAY: u8 = 10;

fn cmd(parts: &[&[u8]]) -> ValkeyCmd {
  ValkeyCmd::new(parts.iter().map(|p| p.to_vec()).collect())
}

fn encode_raw_req(cmds: &[&[&[u8]]]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(cmds.len() as u32).to_le_bytes());
  for argv in cmds {
    out.extend_from_slice(&(argv.len() as u32).to_le_bytes());
    for arg in *argv {
      out.extend_from_slice(&(arg.len() as u32).to_le_bytes());
      out.extend_from_slice(arg);
    }
  }
  out
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32, String> {
  let end = pos.checked_add(4).ok_or("u32 offset overflow")?;
  let bytes: [u8; 4] = buf
    .get(*pos..end)
    .ok_or("truncated u32")?
    .try_into()
    .map_err(|_| "invalid u32")?;
  *pos = end;
  Ok(u32::from_le_bytes(bytes))
}

fn read_len_bytes<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a [u8], String> {
  let len = read_u32(buf, pos)? as usize;
  let end = pos.checked_add(len).ok_or("bytes offset overflow")?;
  let slice = buf.get(*pos..end).ok_or("truncated bytes")?;
  *pos = end;
  Ok(slice)
}

fn decode_raw_value(buf: &[u8], pos: &mut usize) -> Result<ValkeyValue, String> {
  let tag = *buf.get(*pos).ok_or("truncated tag")?;
  *pos += 1;
  match tag {
    TAG_NULL => Ok(ValkeyValue::Null),
    TAG_BOOL_FALSE => Ok(ValkeyValue::Bool(false)),
    TAG_BOOL_TRUE => Ok(ValkeyValue::Bool(true)),
    TAG_INT => {
      let end = pos.checked_add(8).ok_or("i64 overflow")?;
      let bytes: [u8; 8] = buf
        .get(*pos..end)
        .ok_or("truncated i64")?
        .try_into()
        .map_err(|_| "invalid i64")?;
      *pos = end;
      Ok(ValkeyValue::Integer(i64::from_le_bytes(bytes)))
    }
    TAG_DOUBLE => {
      let end = pos.checked_add(8).ok_or("f64 overflow")?;
      let bytes: [u8; 8] = buf
        .get(*pos..end)
        .ok_or("truncated f64")?
        .try_into()
        .map_err(|_| "invalid f64")?;
      *pos = end;
      Ok(ValkeyValue::Double(f64::from_bits(u64::from_le_bytes(
        bytes,
      ))))
    }
    TAG_SIMPLE => Ok(ValkeyValue::Simple(read_len_bytes(buf, pos)?.to_vec())),
    TAG_BULK => Ok(ValkeyValue::Bulk(read_len_bytes(buf, pos)?.to_vec())),
    TAG_ERROR => Ok(ValkeyValue::Error(read_len_bytes(buf, pos)?.to_vec())),
    TAG_ARRAY => {
      let len = read_u32(buf, pos)? as usize;
      let mut items = Vec::with_capacity(len);
      for _ in 0..len {
        items.push(decode_raw_value(buf, pos)?);
      }
      Ok(ValkeyValue::Array(items))
    }
    TAG_MAP => {
      let len = read_u32(buf, pos)? as usize;
      let mut pairs = Vec::with_capacity(len);
      for _ in 0..len {
        let k = decode_raw_value(buf, pos)?;
        let v = decode_raw_value(buf, pos)?;
        pairs.push((k, v));
      }
      Ok(ValkeyValue::Map(pairs))
    }
    TAG_NULL_ARRAY => Ok(ValkeyValue::NullArray),
    other => Err(format!("unknown reply tag {other}")),
  }
}

fn decode_raw_replies(buf: &[u8]) -> Result<Vec<ValkeyValue>, String> {
  let mut pos = 0;
  let cnt = read_u32(buf, &mut pos)? as usize;
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    out.push(decode_raw_value(buf, &mut pos)?);
  }
  if pos != buf.len() {
    return Err("trailing bytes in reply frame".to_owned());
  }
  Ok(out)
}

struct DefaultRawHost {
  depth: usize,
  big_len: usize,
}

impl DefaultRawHost {
  fn nested(depth: usize) -> ValkeyValue {
    let mut v = ValkeyValue::Integer(42);
    for _ in 0..depth {
      v = ValkeyValue::Array(vec![v]);
    }
    v
  }
}

impl ValkeyHost for DefaultRawHost {
  async fn valkey_exec(&self, _binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
    let verb = cmd.arg_li.first().map(Vec::as_slice).unwrap_or_default();
    match verb {
      b"ALL" => Ok(ValkeyValue::Array(vec![
        ValkeyValue::Null,
        ValkeyValue::NullArray,
        ValkeyValue::Bool(false),
        ValkeyValue::Bool(true),
        ValkeyValue::Integer(-9),
        ValkeyValue::Double(1.5),
        ValkeyValue::Simple(b"OK".to_vec()),
        ValkeyValue::Bulk(b"bulk".to_vec()),
        ValkeyValue::Error(b"ERR sample".to_vec()),
        ValkeyValue::Set(vec![ValkeyValue::Integer(1)]),
        ValkeyValue::Map(vec![(
          ValkeyValue::Simple(b"k".to_vec()),
          ValkeyValue::Integer(2),
        )]),
      ])),
      b"DEPTH" => Ok(Self::nested(self.depth)),
      b"BIG" => Ok(ValkeyValue::Bulk(vec![b'x'; self.big_len])),
      _ => Ok(ValkeyValue::Null),
    }
  }

  async fn valkey_pipeline(
    &self,
    binding: &str,
    cmd_li: &[ValkeyCmd],
  ) -> WorkerResult<Vec<ValkeyValue>> {
    let mut out = Vec::with_capacity(cmd_li.len());
    for c in cmd_li {
      out.push(self.valkey_exec(binding, c).await?);
    }
    Ok(out)
  }
}

fn bundle_with_valkey(tid: TenantId, bindings: Vec<ValkeyBindingSpec>) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "ev1_08_valkey", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    valkey_binding_li: bindings,
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

#[test]
fn in_process_valkey_zero_tcp_exec_pipeline_acl_readonly_and_gate() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_ok_row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_ok", None)
      .await
      .expect("vk_ok");
    let tid = TenantId::new(t_ok_row.tenant_id).expect("tid");

    let gate = Rc::new(HostOpGate::default());
    let host = GenericWorkerHost::new(Rc::clone(&plane), MemObjStore::new(), gate).expect("host");
    host
      .prepare_bundle(&bundle_with_valkey(
        tid,
        vec![
          ValkeyBindingSpec {
            binding: Box::from("CACHE"),
            tenant_id: tid,
            db: 0,
            prefix: Box::from("app:"),
            read_only: false,
            allow_script: true,
          },
          ValkeyBindingSpec {
            binding: Box::from("CACHE_RO"),
            tenant_id: tid,
            db: 0,
            prefix: Box::from("app:"),
            read_only: true,
            allow_script: false,
          },
        ],
      ))
      .expect("prepare bundle");

    assert_eq!(host.active_binding_cnt(), 2);

    // Allowed prefix write + read + arithmetic + hash + multi-key + pipeline.
    let set_res = host
      .valkey_exec("CACHE", &cmd(&[b"SET", b"app:k1", b"v1"]))
      .await
      .expect("SET");
    assert_eq!(set_res, ValkeyValue::Simple(b"OK".to_vec()));

    let pipe_res = host
      .valkey_pipeline(
        "CACHE",
        &[
          cmd(&[b"GET", b"app:k1"]),
          cmd(&[b"INCR", b"app:cnt"]),
          cmd(&[b"HSET", b"app:h", b"f", b"hv"]),
          cmd(&[b"HGET", b"app:h", b"f"]),
          cmd(&[b"MGET", b"app:k1", b"app:missing"]),
          cmd(&[b"DEL", b"app:k1"]),
        ],
      )
      .await
      .expect("pipeline");
    assert_eq!(pipe_res.len(), 6);
    assert_eq!(pipe_res[0], ValkeyValue::Bulk(b"v1".to_vec()));
    assert_eq!(pipe_res[1], ValkeyValue::Integer(1));
    assert_eq!(pipe_res[2], ValkeyValue::Integer(1));
    assert_eq!(pipe_res[3], ValkeyValue::Bulk(b"hv".to_vec()));
    assert_eq!(
      pipe_res[4],
      ValkeyValue::Array(vec![ValkeyValue::Bulk(b"v1".to_vec()), ValkeyValue::Null])
    );
    assert_eq!(pipe_res[5], ValkeyValue::Integer(1));

    // Prefix ACL must reject cross-prefix access.
    let acl_err = host
      .valkey_exec("CACHE", &cmd(&[b"SET", b"other:k1", b"x"]))
      .await
      .expect("ACL error reply");
    assert!(matches!(acl_err, ValkeyValue::Error(_)));

    // Read-only binding permits reads and rejects writes.
    let ro_get = host
      .valkey_exec("CACHE_RO", &cmd(&[b"GET", b"app:cnt"]))
      .await
      .expect("RO GET");
    assert_eq!(ro_get, ValkeyValue::Bulk(b"1".to_vec()));

    let ro_set = host
      .valkey_exec("CACHE_RO", &cmd(&[b"SET", b"app:cnt", b"99"]))
      .await
      .expect("RO SET error reply");
    assert!(matches!(ro_set, ValkeyValue::Error(_)));

    // Usage totals recorded via ScopedBindingGate.
    let (ops, bytes) = host.scoped_gate().usage_totals(EngineId::VALKEY);
    assert!(ops >= 9);
    assert!(bytes > 0);

    // Tenant whose EngineMask excludes EngineId::VALKEY is blocked fail-closed.
    let blocked_kv = MemKvStore::new();
    let blocked_plane = Rc::new(TenantPlane::new(blocked_kv).expect("blocked plane"));
    blocked_plane
      .bootstrap_root(EngineMask::one(EngineId::PG).expect("pg bit"))
      .await
      .expect("pg-only root");
    let blocked_row = blocked_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_blocked", None)
      .await
      .expect("blocked tenant");
    let blocked_tid = TenantId::new(blocked_row.tenant_id).expect("blocked tid");
    let blocked_host = GenericWorkerHost::new(
      blocked_plane,
      MemObjStore::new(),
      Rc::new(HostOpGate::default()),
    )
    .expect("blocked host");
    blocked_host
      .prepare_bundle(&bundle_with_valkey(
        blocked_tid,
        vec![ValkeyBindingSpec {
          binding: Box::from("CACHE"),
          tenant_id: blocked_tid,
          db: 0,
          prefix: Box::from("app:"),
          read_only: false,
          allow_script: false,
        }],
      ))
      .expect("prepare blocked bundle");
    let err = blocked_host
      .valkey_exec("CACHE", &cmd(&[b"GET", b"app:k1"]))
      .await
      .expect_err("tenant without VALKEY mask must fail closed");
    assert!(err.to_string().contains("blocked"));
  }));
}

#[test]
fn valkey_exec_raw_into_roundtrip_single_pipeline_types_and_bounds() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_raw", None)
      .await
      .expect("vk_raw");
    let tid = TenantId::new(row.tenant_id).expect("tid");

    let host = GenericWorkerHost::new(
      Rc::clone(&plane),
      MemObjStore::new(),
      Rc::new(HostOpGate::default()),
    )
    .expect("host");
    host
      .prepare_bundle(&bundle_with_valkey(
        tid,
        vec![
          ValkeyBindingSpec {
            binding: Box::from("CACHE"),
            tenant_id: tid,
            db: 0,
            prefix: Box::from("app:"),
            read_only: false,
            allow_script: true,
          },
          ValkeyBindingSpec {
            binding: Box::from("CACHE_RO"),
            tenant_id: tid,
            db: 0,
            prefix: Box::from("app:"),
            read_only: true,
            allow_script: false,
          },
        ],
      ))
      .expect("prepare bundle");

    let mut out = vec![0xAA; 16];
    let single_req = encode_raw_req(&[&[b"SET", b"app:k1", b"v1"]]);
    host
      .valkey_exec_raw_into("CACHE", &single_req, &mut out)
      .await
      .expect("raw SET");
    assert_eq!(
      decode_raw_replies(&out).expect("decode single"),
      vec![ValkeyValue::Simple(b"OK".to_vec())]
    );

    let pipe_req = encode_raw_req(&[
      &[b"GET", b"app:k1"],
      &[b"GET", b"app:missing"],
      &[b"INCR", b"app:cnt"],
      &[b"MGET", b"app:k1", b"app:missing"],
      &[b"SET", b"other:k1", b"x"],
      &[b"LRANGE", b"app:empty", b"0", b"-1"],
      &[b"EVAL", b"return {'hi', false, {2, 3}}", b"0"],
    ]);
    host
      .valkey_exec_raw_into("CACHE", &pipe_req, &mut out)
      .await
      .expect("raw pipeline");
    let decoded = decode_raw_replies(&out).expect("decode pipeline");
    assert_eq!(decoded.len(), 7);
    assert_eq!(decoded[0], ValkeyValue::Bulk(b"v1".to_vec()));
    assert_eq!(decoded[1], ValkeyValue::Null);
    assert_eq!(decoded[2], ValkeyValue::Integer(1));
    assert_eq!(
      decoded[3],
      ValkeyValue::Array(vec![ValkeyValue::Bulk(b"v1".to_vec()), ValkeyValue::Null])
    );
    assert!(matches!(decoded[4], ValkeyValue::Error(_)));
    assert_eq!(decoded[5], ValkeyValue::Array(Vec::new()));
    assert_eq!(
      decoded[6],
      ValkeyValue::Array(vec![
        ValkeyValue::Bulk(b"hi".to_vec()),
        ValkeyValue::Null,
        ValkeyValue::Array(vec![ValkeyValue::Integer(2), ValkeyValue::Integer(3)]),
      ])
    );

    let ro_req = encode_raw_req(&[&[b"SET", b"app:cnt", b"99"]]);
    host
      .valkey_exec_raw_into("CACHE_RO", &ro_req, &mut out)
      .await
      .expect("raw RO error reply");
    assert!(matches!(
      decode_raw_replies(&out).expect("decode RO").as_slice(),
      [ValkeyValue::Error(_)]
    ));

    // Invalid request frames must fail before modifying state.
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &[], &mut out)
        .await
        .is_err()
    );
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &0_u32.to_le_bytes(), &mut out)
        .await
        .is_err()
    );
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &4097_u32.to_le_bytes(), &mut out)
        .await
        .is_err()
    );
    let mut bad_argc = Vec::new();
    bad_argc.extend_from_slice(&1_u32.to_le_bytes());
    bad_argc.extend_from_slice(&0_u32.to_le_bytes());
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &bad_argc, &mut out)
        .await
        .is_err()
    );
    let mut too_many_args = Vec::new();
    too_many_args.extend_from_slice(&1_u32.to_le_bytes());
    too_many_args.extend_from_slice(&4097_u32.to_le_bytes());
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &too_many_args, &mut out)
        .await
        .is_err()
    );
    let empty_verb = encode_raw_req(&[&[b""]]);
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &empty_verb, &mut out)
        .await
        .is_err()
    );
    let mut truncated = encode_raw_req(&[&[b"GET", b"app:k1"]]);
    truncated.pop();
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &truncated, &mut out)
        .await
        .is_err()
    );
    let mut trailing = encode_raw_req(&[&[b"GET", b"app:k1"]]);
    trailing.push(0x01);
    assert!(
      host
        .valkey_exec_raw_into("CACHE", &trailing, &mut out)
        .await
        .is_err()
    );

    // Output above 16 MiB must fail with BodyTooLarge.
    let big_val = vec![b'a'; 1024 * 1024];
    let set_big = encode_raw_req(&[&[b"SET", b"app:big", &big_val]]);
    host
      .valkey_exec_raw_into("CACHE", &set_big, &mut out)
      .await
      .expect("SET big");
    let get_big_cmd: &[&[u8]] = &[b"GET", b"app:big"];
    let get_big_pipe = encode_raw_req(&[get_big_cmd; 17]);
    let oversize_err = host
      .valkey_exec_raw_into("CACHE", &get_big_pipe, &mut out)
      .await
      .expect_err("oversize reply must fail");
    assert!(matches!(
      oversize_err,
      WorkerErr::BodyTooLarge {
        limit: MAX_VALKEY_OUTPUT_BYTES
      }
    ));

    // Verify default ValkeyHost::valkey_exec_raw_into covers all TAG_* variants and MAX_DEPTH.
    let default_host = DefaultRawHost {
      depth: 33,
      big_len: MAX_VALKEY_OUTPUT_BYTES + 1,
    };
    let all_req = encode_raw_req(&[&[b"ALL"]]);
    default_host
      .valkey_exec_raw_into("CACHE", &all_req, &mut out)
      .await
      .expect("default raw ALL");
    let all_decoded = decode_raw_replies(&out).expect("decode ALL");
    assert_eq!(
      all_decoded,
      vec![ValkeyValue::Array(vec![
        ValkeyValue::Null,
        ValkeyValue::NullArray,
        ValkeyValue::Bool(false),
        ValkeyValue::Bool(true),
        ValkeyValue::Integer(-9),
        ValkeyValue::Double(1.5),
        ValkeyValue::Simple(b"OK".to_vec()),
        ValkeyValue::Bulk(b"bulk".to_vec()),
        ValkeyValue::Error(b"ERR sample".to_vec()),
        ValkeyValue::Array(vec![ValkeyValue::Integer(1)]),
        ValkeyValue::Map(vec![(
          ValkeyValue::Simple(b"k".to_vec()),
          ValkeyValue::Integer(2),
        )]),
      ])]
    );
    let depth_req = encode_raw_req(&[&[b"DEPTH"]]);
    assert!(
      default_host
        .valkey_exec_raw_into("CACHE", &depth_req, &mut out)
        .await
        .is_err()
    );
    let big_req = encode_raw_req(&[&[b"BIG"]]);
    assert!(matches!(
      default_host
        .valkey_exec_raw_into("CACHE", &big_req, &mut out)
        .await,
      Err(WorkerErr::BodyTooLarge {
        limit: MAX_VALKEY_OUTPUT_BYTES
      })
    ));
    let default_empty_verb = default_host
      .valkey_exec_raw_into("CACHE", &empty_verb, &mut out)
      .await
      .expect_err("default raw impl must reject empty command name");
    assert!(
      default_empty_verb
        .to_string()
        .contains("empty valkey command name")
    );
  }));
}

#[test]
fn valkey_tenant_resource_cache_invalidates_on_clear_sessions() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_cache", None)
      .await
      .expect("vk_cache");
    let tid = TenantId::new(row.tenant_id).expect("tid");
    let sys = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("pid"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let admin = PrincipalId::new(
      plane
        .create_principal(&sys, "vk_admin", CapMask::TENANT_ADMIN)
        .await
        .expect("admin")
        .principal_id,
    )
    .expect("admin id");
    plane
      .valkey_control(tid, admin, ValkeyOp::Enable)
      .await
      .expect("enable valkey");

    let host = GenericWorkerHost::new(
      Rc::clone(&plane),
      MemObjStore::new(),
      Rc::new(HostOpGate::default()),
    )
    .expect("host");
    let bundle = bundle_with_valkey(
      tid,
      vec![ValkeyBindingSpec {
        binding: Box::from("CACHE"),
        tenant_id: tid,
        db: 0,
        prefix: Box::from("app:"),
        read_only: false,
        allow_script: false,
      }],
    );
    host.prepare_bundle(&bundle).expect("prepare bundle");

    let mut out = Vec::new();
    host
      .valkey_exec_raw_into(
        "CACHE",
        &encode_raw_req(&[&[b"SET", b"app:c", b"1"]]),
        &mut out,
      )
      .await
      .expect("initial write");
    assert_eq!(
      decode_raw_replies(&out).expect("decode"),
      vec![ValkeyValue::Simple(b"OK".to_vec())]
    );

    // Flip tenant to replica; cached mode remains writable until clear_sessions() runs.
    plane
      .valkey_control(
        tid,
        admin,
        ValkeyOp::ReplicaSet {
          host: "127.0.0.1".to_owned(),
          port: 6379,
          credential_id: None,
        },
      )
      .await
      .expect("replica set");
    host
      .valkey_exec_raw_into(
        "CACHE",
        &encode_raw_req(&[&[b"SET", b"app:c", b"2"]]),
        &mut out,
      )
      .await
      .expect("cached writable before clear_sessions");
    assert_eq!(
      decode_raw_replies(&out).expect("decode"),
      vec![ValkeyValue::Simple(b"OK".to_vec())]
    );

    // prepare_bundle() invokes clear_sessions(), invalidating cached tenant resource mode.
    // Replica sessions reject writes and read from `VALKEY_SPACE_ROTATION` (empty here).
    host.prepare_bundle(&bundle).expect("refresh bundle");
    host
      .valkey_exec_raw_into(
        "CACHE",
        &encode_raw_req(&[&[b"SET", b"app:c", b"3"]]),
        &mut out,
      )
      .await
      .expect("replica write error reply");
    assert!(matches!(
      decode_raw_replies(&out).expect("decode").as_slice(),
      [ValkeyValue::Error(_)]
    ));
    host
      .valkey_exec_raw_into("CACHE", &encode_raw_req(&[&[b"GET", b"app:c"]]), &mut out)
      .await
      .expect("replica read");
    assert_eq!(
      decode_raw_replies(&out).expect("decode"),
      vec![ValkeyValue::Null]
    );

    plane
      .valkey_control(tid, admin, ValkeyOp::ReplicaRm)
      .await
      .expect("replica rm");
    host.prepare_bundle(&bundle).expect("refresh bundle 2");
    host
      .valkey_exec_raw_into("CACHE", &encode_raw_req(&[&[b"GET", b"app:c"]]), &mut out)
      .await
      .expect("primary read after replica rm");
    assert_eq!(
      decode_raw_replies(&out).expect("decode"),
      vec![ValkeyValue::Bulk(b"2".to_vec())]
    );
    host
      .valkey_exec_raw_into(
        "CACHE",
        &encode_raw_req(&[&[b"SET", b"app:c", b"3"]]),
        &mut out,
      )
      .await
      .expect("writable after replica rm");
    assert_eq!(
      decode_raw_replies(&out).expect("decode"),
      vec![ValkeyValue::Simple(b"OK".to_vec())]
    );
  }));
}

#[test]
fn server_worker_host_forwards_valkey_exec_raw_into() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_srv", None)
      .await
      .expect("vk_srv");
    let tid = TenantId::new(row.tenant_id).expect("tid");
    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(kv, Rc::clone(&plane), &AnyDbConfig::default())
        .expect("pg engine"),
    );
    let host = ServerWorkerHost::new(engine, MemObjStore::new(), &[], &[]).expect("host");
    host
      .prepare_bundle(&bundle_with_valkey(
        tid,
        vec![ValkeyBindingSpec {
          binding: Box::from("CACHE"),
          tenant_id: tid,
          db: 0,
          prefix: Box::from("srv:"),
          read_only: false,
          allow_script: false,
        }],
      ))
      .expect("prepare bundle");

    let mut out = Vec::new();
    let req = encode_raw_req(&[&[b"SET", b"srv:x", b"ok"], &[b"GET", b"srv:x"]]);
    host
      .valkey_exec_raw_into("CACHE", &req, &mut out)
      .await
      .expect("server host raw exec");
    assert_eq!(
      decode_raw_replies(&out).expect("decode"),
      vec![
        ValkeyValue::Simple(b"OK".to_vec()),
        ValkeyValue::Bulk(b"ok".to_vec()),
      ]
    );
  }));
}
