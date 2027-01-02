//! Regression suite for `w5v-valkey-r5`: `GV11_11`, `GV11_12`, `GV11_13`, `GV11_14`, `GV11_32`, `GV11_33`.

use core::pin::pin;
use std::{error::Error, net::SocketAddr, rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{SYS_VALKEY_DOMAIN_PREFIX, VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, FlushReclaimBlock, FlushReclaimCfg, FlushTaskTarget, Meter, Session, publish_flush_db,
  reclaim_retired_db,
  replica::{
    LeaseCheck, ReaderLease, lease_key, load_reader_lease, reader_key, reader_owner, release_lease,
    renew_lease, save_reader_lease, try_acquire_lease, verify_lease_in_txn,
  },
  wire::{Listeners, PlainAccept, ServeCfg, serve_listeners},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::Error as ReplError;
use anyframe::{FrameSpec, INCOMPAT_CANONICAL_STRICT, encode_frame};
use hio::{
  Either, MockRuntime, Runtime,
  buf::{AsyncReadRent, LocalBufMut, WriteRentExt},
  select,
  tcp::{TcpStream, connect, listen},
  time::sleep,
};
use hio_sync::{AbortSource, AbortToken};
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const TAG_ZSET: u8 = 4;
const ENC_INLINE: u8 = 1;
const FLUSH_GEN_BASE: u64 = 1_u64 << 63;

fn session(org: u64, resource: u64, prefix: &[u8]) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: prefix.to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
    .await?;
  assert_eq!(used, raw.len());
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

async fn exec<K: KvStore>(
  store: &K,
  sess: &mut Session,
  args: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut wire = format!("*{}\r\n", args.len()).into_bytes();
  for arg in args {
    wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    wire.extend_from_slice(arg);
    wire.extend_from_slice(b"\r\n");
  }
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, &wire, &mut out, &abort.token())
    .await?;
  assert_eq!(used, wire.len());
  Ok(out.as_slice().to_vec())
}

fn meta_key(org: u64, generation: u64, raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(org), generation, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

async fn put_raw(store: &MemKvStore, key: Vec<u8>, value: Vec<u8>) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(value),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

fn ctrl_key(org: OrgId, tag: u8, id: Option<u64>) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 17);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(tag);
  if let Some(id) = id {
    out.extend_from_slice(&id.to_be_bytes());
  }
  out
}

fn seal_ctrl(magic: [u8; 4], payload: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  let spec = FrameSpec {
    incompat_flags: INCOMPAT_CANONICAL_STRICT,
    ..FrameSpec::raw(magic, 1)
  };
  Ok(encode_frame(spec, payload)?)
}

#[test]
fn gv11_11_reader_lease_vkrl_anyframe_and_flush_gen_base_rejected() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1111);
    let resource = 1_u64;
    let owner = reader_owner(7, 2);
    let lease = ReaderLease {
      expire_ms: now_ms() + 60_000,
      generation_li: vec![resource],
    };
    save_reader_lease(&store, org, resource, owner, &lease).await?;

    let rk = reader_key(org, resource, owner);
    let raw_rk = store.get(&rk, None, None).await?.ok_or("missing VKRL")?;
    assert!(raw_rk.starts_with(b"VKRL"));
    assert_eq!(
      load_reader_lease(&store, org, resource, owner).await?,
      Some(lease.clone())
    );

    let published = publish_flush_db(&store, org, resource, 0, resource).await?;
    let target = FlushTaskTarget {
      org,
      resource,
      db: 0,
      retired_gen: published.retired_gen,
    };
    let blocked =
      reclaim_retired_db(&store, target, now_ms(), None, FlushReclaimCfg::default()).await?;
    assert_eq!(blocked.blocked, Some(FlushReclaimBlock::Readers));

    // Bit flip, truncation, trailing garbage, and raw legacy BE bytes must fail closed
    // in both load_reader_lease and reclaim_retired_db.
    let mut flipped = raw_rk.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 0x01;
    put_raw(&store, rk.clone(), flipped).await?;
    assert!(
      load_reader_lease(&store, org, resource, owner)
        .await
        .is_err()
    );
    assert!(
      reclaim_retired_db(&store, target, now_ms(), None, FlushReclaimCfg::default())
        .await
        .is_err()
    );

    put_raw(&store, rk.clone(), raw_rk[..raw_rk.len() - 1].to_vec()).await?;
    assert!(
      load_reader_lease(&store, org, resource, owner)
        .await
        .is_err()
    );
    assert!(
      reclaim_retired_db(&store, target, now_ms(), None, FlushReclaimCfg::default())
        .await
        .is_err()
    );

    let mut trailing = raw_rk.clone();
    trailing.push(0);
    put_raw(&store, rk.clone(), trailing).await?;
    assert!(
      load_reader_lease(&store, org, resource, owner)
        .await
        .is_err()
    );

    let mut legacy_be = Vec::new();
    legacy_be.extend_from_slice(&(now_ms() + 60_000).to_be_bytes());
    legacy_be.extend_from_slice(&resource.to_be_bytes());
    put_raw(&store, rk.clone(), legacy_be).await?;
    assert!(
      load_reader_lease(&store, org, resource, owner)
        .await
        .is_err()
    );

    // Restore valid VKRL and confirm flush_gen == FLUSH_GEN_BASE is rejected symmetrically.
    put_raw(&store, rk, raw_rk).await?;
    let alloc_k = ctrl_key(org, b'h', None);
    let base_frame = seal_ctrl(*b"VKFG", &FLUSH_GEN_BASE.to_le_bytes())?;
    put_raw(&store, alloc_k, base_frame).await?;
    assert!(
      publish_flush_db(&store, org, resource, 0, published.active_gen)
        .await
        .is_err()
    );
    Ok(())
  })
}

#[test]
fn gv11_32_replica_lease_vkwl_anyframe_validation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1132);
    let resource = 3_u64;
    let tok = try_acquire_lease(&store, org, resource, 42, 5_000, 1_000)
      .await?
      .ok_or("acquire")?;
    assert_eq!(tok.epoch, 1);

    let lk = lease_key(org, resource);
    let raw_lk = store.get(&lk, None, None).await?.ok_or("missing VKWL")?;
    assert!(raw_lk.starts_with(b"VKWL"));

    // Corrupting any byte, truncating, appending trailing bytes, or sealing epoch=0 fails closed.
    for bad in [
      {
        let mut v = raw_lk.clone();
        let last = v.len() - 1;
        v[last] ^= 0x80;
        v
      },
      raw_lk[..raw_lk.len() - 1].to_vec(),
      {
        let mut v = raw_lk.clone();
        v.push(0xaa);
        v
      },
      {
        let mut payload = Vec::new();
        payload.extend_from_slice(&42_u64.to_le_bytes());
        payload.extend_from_slice(&0_u64.to_le_bytes());
        payload.extend_from_slice(&20_000_u64.to_le_bytes());
        seal_ctrl(*b"VKWL", &payload)?
      },
    ] {
      put_raw(&store, lk.clone(), bad).await?;
      assert!(matches!(
        try_acquire_lease(&store, org, resource, 42, 5_000, 2_000).await,
        Err(ReplError::Corrupt)
      ));
      assert!(matches!(
        renew_lease(&store, org, resource, tok, 5_000, 2_000).await,
        Err(ReplError::Corrupt)
      ));
      assert!(matches!(
        release_lease(&store, org, resource, tok).await,
        Err(ReplError::Corrupt)
      ));
      let mut txn = store.begin(None).await?;
      let mut fences = Vec::new();
      let res = verify_lease_in_txn(
        &store,
        &mut txn,
        &mut fences,
        LeaseCheck {
          org,
          resource,
          token: tok,
          now_ms: 2_000,
        },
      )
      .await;
      let _ = txn.rollback().await;
      assert!(matches!(res, Err(ReplError::Corrupt)));
    }

    // Valid record still renews and releases cleanly.
    put_raw(&store, lk, raw_lk).await?;
    assert!(renew_lease(&store, org, resource, tok, 5_000, 2_000).await?);
    assert!(release_lease(&store, org, resource, tok).await?);
    let next_tok = try_acquire_lease(&store, org, resource, 99, 5_000, 2_100)
      .await?
      .ok_or("takeover after release")?;
    assert_eq!(next_tok.epoch, 2);
    Ok(())
  })
}

#[test]
fn gv11_13_and_gv11_33_zset_rejects_neg_zero_in_inline_and_zset_alg() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1113, 1, b"p:");

    // 1. Inline ZSet with raw -0.0 bit pattern must be rejected symmetrically.
    let inline_k = meta_key(1113, 1, b"p:zinl");
    let mut inline_row = Vec::new();
    inline_row.extend_from_slice(&0_u64.to_le_bytes());
    inline_row.push(TAG_ZSET);
    inline_row.push(ENC_INLINE);
    inline_row.push(1);
    inline_row.push(1);
    inline_row.push(b'm');
    inline_row.extend_from_slice(&(-0.0_f64).to_bits().to_le_bytes());
    put_raw(&store, inline_k, inline_row).await?;
    assert_eq!(
      run(&store, &mut s, "ZSCORE p:zinl m\r\n").await?,
      "-ERR storage error\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "ZCARD p:zinl\r\n").await?,
      "-ERR storage error\r\n"
    );

    // 2. Outline ZSet whose ZSET_MEMBER_TAG (b'z') subkey holds -0.0 must be rejected
    // by both ZSCORE (zset.rs) and ZINTER/ZINTERSTORE (zset_alg/scan.rs).
    let big = vec![b'a'; 600];
    assert_eq!(
      exec(&store, &mut s, &[b"ZADD", b"p:zout", b"1", &big]).await?,
      b":1\r\n"
    );
    assert_eq!(run(&store, &mut s, "SADD p:set a\r\n").await?, ":1\r\n");
    let out_k = meta_key(1113, 1, b"p:zout");
    let head = store.get(&out_k, None, None).await?.ok_or("missing zout")?;
    let instance = &head[10..26];
    let mut member_sub = out_k.clone();
    member_sub.push(b'z');
    member_sub.extend_from_slice(instance);
    member_sub.extend_from_slice(&big);
    put_raw(
      &store,
      member_sub,
      (-0.0_f64).to_bits().to_le_bytes().to_vec(),
    )
    .await?;

    assert_eq!(
      exec(&store, &mut s, &[b"ZSCORE", b"p:zout", &big]).await?,
      b"-ERR storage error\r\n"
    );
    // Seed a matching outline member in p:zother so filter_by_score reads p:zout's member subkey.
    assert_eq!(
      exec(&store, &mut s, &[b"ZADD", b"p:zother", b"2", &big]).await?,
      b":1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "ZINTER 2 p:zother p:zout\r\n").await?,
      "-ERR storage error\r\n"
    );
    Ok(())
  })
}

#[test]
fn gv11_14_inline_hash_get_many_large_hmget_and_httl() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1114, 1, b"p:");

    let mut hset_args: Vec<String> = vec!["HSET".to_owned(), "p:h32".to_owned()];
    for i in 0..32_usize {
      hset_args.push(format!("f{i:02}"));
      hset_args.push(format!("v{i:02}"));
    }
    let hset_refs: Vec<&[u8]> = hset_args.iter().map(String::as_bytes).collect();
    assert_eq!(exec(&store, &mut s, &hset_refs).await?, b":32\r\n");

    // Issue HMGET with 64 targets (> 16 threshold) mixing hits, duplicates, and out-of-range misses.
    let mut hmget_args: Vec<String> = vec!["HMGET".to_owned(), "p:h32".to_owned()];
    let mut expected_vals: Vec<Option<String>> = Vec::new();
    for i in 0..64_usize {
      if i % 3 == 0 {
        let idx = (i * 7) % 32;
        hmget_args.push(format!("f{idx:02}"));
        expected_vals.push(Some(format!("v{idx:02}")));
      } else if i % 3 == 1 {
        hmget_args.push(format!("a_missing_{i:02}"));
        expected_vals.push(None);
      } else {
        hmget_args.push(format!("z_missing_{i:02}"));
        expected_vals.push(None);
      }
    }
    let hmget_refs: Vec<&[u8]> = hmget_args.iter().map(String::as_bytes).collect();
    let mut expected_wire = format!("*{}\r\n", expected_vals.len()).into_bytes();
    for item in expected_vals {
      match item {
        Some(v) => expected_wire.extend_from_slice(format!("${}\r\n{}\r\n", v.len(), v).as_bytes()),
        None => expected_wire.extend_from_slice(b"$-1\r\n"),
      }
    }
    assert_eq!(exec(&store, &mut s, &hmget_refs).await?, expected_wire);

    // Issue HTTL with 40 targets (> 16 threshold): existing inline fields have no TTL (-1), missing -> -2.
    let mut httl_args: Vec<String> = vec![
      "HTTL".to_owned(),
      "p:h32".to_owned(),
      "FIELDS".to_owned(),
      "40".to_owned(),
    ];
    let mut expected_httl = b"*40\r\n".to_vec();
    for i in 0..40_usize {
      if i < 32 {
        httl_args.push(format!("f{i:02}"));
        expected_httl.extend_from_slice(b":-1\r\n");
      } else {
        httl_args.push(format!("miss_{i:02}"));
        expected_httl.extend_from_slice(b":-2\r\n");
      }
    }
    let httl_refs: Vec<&[u8]> = httl_args.iter().map(String::as_bytes).collect();
    assert_eq!(exec(&store, &mut s, &httl_refs).await?, expected_httl);
    Ok(())
  })
}

async fn write_bytes(stream: &mut TcpStream, data: &[u8]) -> TestResult {
  stream.write_all(data.to_vec()).await.0?;
  Ok(())
}

async fn read_line_crlf(stream: &mut TcpStream) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut buf = Vec::new();
  loop {
    let chunk = vec![0_u8; 64];
    let (res, filled) = stream.read(chunk).await;
    let n = res?;
    if n == 0 {
      return Err("unexpected EOF".into());
    }
    buf.extend_from_slice(&filled[..n]);
    if buf.ends_with(b"\r\n") {
      return Ok(buf);
    }
  }
}

#[test]
fn gv11_12_recv_window_large_command_with_trailing_byte_continues_cleanly() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let store = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("root")?;
    let id = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: admin,
          db: 0,
          prefix: b"p:".to_vec(),
          mask: VALKEY_ALL,
        },
      )
      .await?;
    let token = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: tenant,
        caller_principal_id: admin,
        principal_id: None,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "gv11-12",
        engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
        cap_mask: CapMask::from_raw(VALKEY_ALL),
        resource_id: Some(id),
        expires_ms: None,
      })
      .await?
      .token;

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let listener = listen(addr)?;
    let bound = listener.local_addr()?;
    let stop = AbortSource::new();
    let cfg = ServeCfg::new(1, 1000)
      .with_refresh(Duration::from_secs(60))
      .with_io_timeout(Duration::from_secs(5))
      .with_output_limit(1024 * 1024);
    let srv_stop: AbortToken = stop.token();
    let srv = hio::spawn_local(async move {
      let _ = Box::pin(serve_listeners::<_, _, PlainAccept, TcpStream>(
        Listeners::new(listener, None, false, PlainAccept),
        plane,
        store.clone(),
        store,
        cfg,
        srv_stop,
      ))
      .await;
    });

    let client_task = async {
      let mut client = connect(bound).await?;
      let resource_str = id.get().to_string();
      let auth = format!(
        "*3\r\n$4\r\nAUTH\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
        resource_str.len(),
        resource_str,
        token.len(),
        token
      );
      write_bytes(&mut client, auth.as_bytes()).await?;
      assert_eq!(read_line_crlf(&mut client).await?, b"+OK\r\n");

      // Send a 128 KiB SET payload followed by 1 byte `*` of the next command,
      // forcing RecvWindow::consume to compact and drop the oversized Heap buffer.
      let big_val = vec![b'x'; 128 * 1024];
      let mut req =
        format!("*3\r\n$3\r\nSET\r\n$5\r\np:big\r\n${}\r\n", big_val.len()).into_bytes();
      req.extend_from_slice(&big_val);
      req.extend_from_slice(b"\r\n*");
      write_bytes(&mut client, &req).await?;
      assert_eq!(read_line_crlf(&mut client).await?, b"+OK\r\n");

      // Complete the next command (`*1\r\n$4\r\nPING\r\n`) whose leading `*` remained buffered.
      write_bytes(&mut client, b"1\r\n$4\r\nPING\r\n").await?;
      assert_eq!(read_line_crlf(&mut client).await?, b"+PONG\r\n");
      drop(client);
      stop.abort();
      Ok::<(), Box<dyn Error>>(())
    };
    let res = match select(pin!(client_task), sleep(Duration::from_secs(10))).await {
      Either::Left(r) => r,
      Either::Right(()) => Err("wire test timed out".into()),
    };
    let _ = srv.await;
    res
  })
}
