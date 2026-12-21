//! Regression tests for the r31b01, r31b02 and r31b09 KV lane fixes.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv::{
  KeyspaceCodec, KvClient, ScanLockReq, TiKvTxn, TxnCfg, TxnMode,
  rpc::{KvTxnRpc, RollbackReq},
};
use anydb_kv_proto::{
  errorpb,
  kvrpcpb::{
    Action, CheckTxnStatusResponse, KeyError, LockInfo, Op, PessimisticLockResponse,
    PessimisticRollbackResponse, ScanLockResponse,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use hio::Runtime;

use super::{
  batch_h2::{ok_batch_resp, spawn_batch_store},
  script::{TestResult, fast_retry_cfg, ready_pd_region, spawn_scripted_pd},
};

type KeyLog = Rc<RefCell<Vec<Vec<Vec<u8>>>>>;
type ScanLog = Rc<RefCell<Vec<(Vec<u8>, Vec<u8>)>>>;

fn codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(7).expect("valid keyspace"), "ks_r31_lane")
}

fn lock_info(key: Vec<u8>, lock_ts: u64, ttl: u64) -> LockInfo {
  LockInfo {
    primary_lock: key.clone(),
    lock_version: lock_ts,
    key,
    lock_ttl: ttl,
    lock_type: Op::PessimisticLock as i32,
    txn_size: 1,
    ..LockInfo::default()
  }
}

#[test]
fn r31b01_physical_pessimistic_rollback_keeps_single_prefix() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = codec();
    let logical = b"secondary".to_vec();
    let packed = codec.pack_key(&logical);
    let calls: KeyLog = Rc::new(RefCell::new(Vec::new()));
    let capture = Rc::clone(&calls);
    let store = spawn_batch_store(Rc::new(move |_, req: BatchReq| {
      let capture = Rc::clone(&capture);
      Box::pin(async move {
        if let Some(batch_req::Cmd::PessimisticRollback(call)) = req.cmd.as_ref() {
          capture.borrow_mut().push(call.key_li.clone());
          return BatchResp {
            cmd: Some(batch_resp::Cmd::PessimisticRollback(
              PessimisticRollbackResponse::default(),
            )),
          };
        }
        ok_batch_resp(&req)
      })
    }))?;
    let pd = spawn_scripted_pd(
      store,
      Rc::new(|_, _| Box::pin(async { vec![ready_pd_region(1, &[], &[], 1)] })),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3, 4));
    client
      .pessimistic_rollback_physical(RollbackReq {
        key_li: vec![packed.clone()],
        start_ts: 10,
        for_update_ts: 10,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    client
      .pessimistic_rollback(RollbackReq {
        key_li: vec![logical],
        start_ts: 10,
        for_update_ts: 10,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    let snapshot = calls.borrow().clone();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0], vec![packed.clone()]);
    assert_eq!(snapshot[1], vec![packed]);
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn r31b02_scan_lock_regroups_when_refresh_shrinks_region() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = codec();
    let start = b"a".to_vec();
    let mid = b"m".to_vec();
    let end = b"z".to_vec();
    let p_start = codec.pack_key(&start);
    let p_mid = codec.pack_key(&mid);
    let p_end = codec.pack_key(&end);
    let p_key = codec.pack_key(b"b");
    let scans: ScanLog = Rc::new(RefCell::new(Vec::new()));
    let scan_ref = Rc::clone(&scans);
    let srv_start = p_start.clone();
    let srv_start2 = p_start.clone();
    let srv_end = p_end.clone();
    let srv_mid = p_mid.clone();
    let srv_key = p_key.clone();
    let store = spawn_batch_store(Rc::new(move |_, req: BatchReq| {
      let scan_ref = Rc::clone(&scan_ref);
      let srv_start = srv_start.clone();
      let srv_start2 = srv_start2.clone();
      let srv_end = srv_end.clone();
      let srv_mid = srv_mid.clone();
      let srv_key = srv_key.clone();
      Box::pin(async move {
        if let Some(batch_req::Cmd::ScanLock(call)) = req.cmd.as_ref() {
          scan_ref
            .borrow_mut()
            .push((call.start_key.clone(), call.end_key.clone()));
          if scan_ref.borrow().len() == 1 {
            assert_eq!(call.start_key, srv_start);
            assert_eq!(call.end_key, srv_end);
            return BatchResp {
              cmd: Some(batch_resp::Cmd::ScanLock(ScanLockResponse {
                region_error: Some(Box::new(errorpb::Error {
                  region_not_found: Some(Box::new(errorpb::RegionNotFound { region_id: 10 })),
                  ..errorpb::Error::default()
                })),
                ..ScanLockResponse::default()
              })),
            };
          }
          assert_eq!(call.start_key, srv_start2);
          assert_eq!(call.end_key, srv_mid);
          return BatchResp {
            cmd: Some(batch_resp::Cmd::ScanLock(ScanLockResponse {
              lock_li: vec![lock_info(srv_key.clone(), 10, 1_000)],
              ..ScanLockResponse::default()
            })),
          };
        }
        ok_batch_resp(&req)
      })
    }))?;
    let pd_start = p_start.clone();
    let pd_start2 = p_start.clone();
    let pd_end = p_end.clone();
    let pd_mid = p_mid.clone();
    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |seq, _| {
        let pd_start = pd_start.clone();
        let pd_start2 = pd_start2.clone();
        let pd_end = pd_end.clone();
        let pd_mid = pd_mid.clone();
        Box::pin(async move {
          if seq == 1 {
            vec![ready_pd_region(10, &pd_start, &pd_end, 1)]
          } else {
            vec![ready_pd_region(11, &pd_start2, &pd_mid, 2)]
          }
        })
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(4, 6));
    let page = client
      .scan_lock(ScanLockReq {
        start,
        end,
        max_version: 100,
        limit: 16,
        max_byte: 4_096,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(page.region_end, mid);
    assert_eq!(page.lock_li.len(), 1);
    let scan_snapshot = scans.borrow().clone();
    assert_eq!(scan_snapshot.len(), 2);
    assert_eq!(scan_snapshot[1], (p_start, p_mid));
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn r31b09_long_txn_detects_expired_pessimistic_lock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = codec();
    let packed = codec.pack_key(b"hot");
    let lock_cnt = Rc::new(Cell::new(0_u32));
    let check_cnt = Rc::new(Cell::new(0_u32));
    let rollback_li: KeyLog = Rc::new(RefCell::new(Vec::new()));
    let lock_ref = Rc::clone(&lock_cnt);
    let check_ref = Rc::clone(&check_cnt);
    let rollback_ref = Rc::clone(&rollback_li);
    let srv_key = packed.clone();
    let store = spawn_batch_store(Rc::new(move |_, req: BatchReq| {
      let lock_ref = Rc::clone(&lock_ref);
      let check_ref = Rc::clone(&check_ref);
      let rollback_ref = Rc::clone(&rollback_ref);
      let srv_key = srv_key.clone();
      Box::pin(async move {
        match req.cmd.as_ref() {
          Some(batch_req::Cmd::PessimisticLock(_)) => {
            let attempt = lock_ref.get().saturating_add(1);
            lock_ref.set(attempt);
            if attempt == 1 {
              return BatchResp {
                cmd: Some(batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
                  error_li: vec![KeyError {
                    locked: Some(Box::new(lock_info(srv_key, 1 << 18, 20))),
                    ..KeyError::default()
                  }],
                  ..PessimisticLockResponse::default()
                })),
              };
            }
            BatchResp {
              cmd: Some(batch_resp::Cmd::PessimisticLock(
                PessimisticLockResponse::default(),
              )),
            }
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => {
            check_ref.set(check_ref.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                action: Action::TtlExpirePessimisticRollback as i32,
                ..CheckTxnStatusResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::PessimisticRollback(call)) => {
            rollback_ref.borrow_mut().push(call.key_li.clone());
            BatchResp {
              cmd: Some(batch_resp::Cmd::PessimisticRollback(
                PessimisticRollbackResponse::default(),
              )),
            }
          }
          _ => ok_batch_resp(&req),
        }
      })
    }))?;
    let pd = spawn_scripted_pd(
      store,
      Rc::new(|_, _| Box::pin(async { vec![ready_pd_region(1, &[], &[], 1)] })),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(4, 6));
    let cfg = TxnCfg {
      mode: TxnMode::Pessimistic,
      forbid_one_pc: true,
      forbid_async_commit: true,
      ..TxnCfg::new()
    };
    let mut txn = TiKvTxn::begin_at(client, cfg, TimeoutBudget::empty(), 1).await?;
    txn.ensure_primary(b"hot");
    thread::sleep(Duration::from_millis(30));
    txn.lock(&[b"hot".to_vec()], false).await?;
    assert!(check_cnt.get() >= 1, "expired lock must enter resolution");
    let rollback_snapshot = rollback_li.borrow().clone();
    assert!(!rollback_snapshot.is_empty());
    assert_eq!(rollback_snapshot[0], vec![packed]);
    txn.rollback().await?;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}
