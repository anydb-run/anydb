use super::*;

#[hio::test]
async fn policy_enforces_20kib_limit_before_parsing_and_handles_many_keys_linearly() {
  let (kv, obj) = (MemKvStore::new(), MemObjStore::new());
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_, _, ak, sk) =
    setup_tenant_owner(&plane, "ar13-pol", "ar13pol", b"secret-ar13-policy").await;

  let stop = Shutdown::new();
  let bound = bind_test(kv, obj, None, stop.clone());
  let (addr, srv) = (
    bound.local_addr().expect("addr"),
    spawn_local(async move { bound.serve().await }),
  );
  let (host, creds) = (addr.to_string(), (ak.as_str(), sk.as_slice()));
  assert_eq!(
    send_signed((addr, &host), "PUT", "/pol-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  macro_rules! put_pol {
    ($b:expr) => {
      send_signed((addr, &host), "PUT", "/pol-bkt?policy", creds, &[], $b).await
    };
  }
  let over = format!(
    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pol-bkt/*","Condition":{{"StringEquals":{{"aws:Referer":["{}"]}}}}}}],"Pad":"end"}}"#,
    "a".repeat(21 * 1024)
  );
  let r = put_pol!(over.as_bytes());
  assert_s3_err(&r, 400, "MalformedPolicy", "oversized structured policy");

  let r = put_pol!(&vec![0xffu8; 21 * 1024]);
  assert_s3_err(&r, 400, "MalformedPolicy", "oversized binary policy");
  assert!(r.body_str().contains("exceeds 20 KiB limit"));

  let keys_json: Vec<String> = (0..1500).map(|i| format!(r#""k{i}":1"#)).collect();
  let many = format!(
    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Deny","Principal":{{"AWS":"123456789012"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pol-bkt/*","Condition":{{"StringEquals":{{"aws:PrincipalAccount":"1"}}}}}}],"Extra":{{{}}}}}"#,
    keys_json.join(",")
  );
  assert!(many.len() <= 20 * 1024);
  let r = put_pol!(many.as_bytes());
  assert!(r.status == 204 && r.header("x-amz-request-id").is_some());
  let r = put_pol!(many.replacen(r#""k10":1"#, r#""k0":1"#, 1).as_bytes());
  assert_s3_err(&r, 400, "MalformedPolicy", "duplicate key policy");
  assert!(r.body_str().contains("duplicate key"));
  stop.trigger();
  let _ = srv.await;
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn bound_server_early_exit_without_stop_trigger_wakes_sweep_task() {
  let stop = Shutdown::new();
  let bound = bind_test(
    MemKvStore::new(),
    MemObjStore::new(),
    Some(Duration::from_secs(60)),
    stop.clone(),
  );
  let mut rounds = 0_usize;
  let srv = spawn_local(async move {
    bound
      .serve_with_accept(async |_, _| {
        rounds += 1;
        if rounds == 1 {
          sleep(Duration::from_millis(20)).await;
        }
        Ok(None)
      })
      .await
  });
  timeout(Duration::from_millis(500), srv)
    .await
    .expect("serve exit 500ms")
    .expect("no panic")
    .expect("no io err");
  assert!(!stop.hit());
}

#[hio::test]
async fn sweep_pending_cleanups_paginates_past_256_and_isolates_item_failure() {
  let (kv, obj, ak, sk) = setup_sweep_env("ar13-swp", "ar13swp", b"secret-ar13-sweep").await;
  stage_bucket_aborted_uploads(&kv, &obj, (&ak, &sk), ("sweep-bkt", "u"), (260, 1)).await;
  assert_eq!(blob_count(&obj, 512).await, 260);
  sleep(Duration::from_millis(10)).await;

  let bad_blob_key = obj.recorded_puts.borrow()[0].clone();
  *obj.fail_key_substr.borrow_mut() = Some(bad_blob_key.clone());
  let bound2 = bind_test(kv, obj.clone(), None, Shutdown::new());

  let mut swept = 0usize;
  let mut err_rounds = 0usize;
  for r in 0..16 {
    match bound2.store().sweep_pending_cleanups(None).await {
      Ok(n) => swept += n,
      Err(err) => {
        assert_eq!(err.code(), S3ErrCode::InvalidArgument);
        err_rounds += 1;
        if r > 0 && err_rounds >= 2 {
          break;
        }
      }
    }
  }
  assert_eq!(err_rounds, 2);
  let page = obj
    .list_page(&ListPageReq::prefix("", 512))
    .await
    .expect("list");
  assert!(page.item_li.len() == 1 && page.item_li[0].key.as_str() == bad_blob_key);
  assert!(swept > 0);

  *obj.fail_key_substr.borrow_mut() = None;
  assert!(sweep_ok!(bound2.store()) == 1 && blob_count(&obj, 512).await == 0);
}

#[hio::test]
async fn ar22_01_inflight_sweep_cancels_on_stop_without_next_page_or_item() {
  let (kv, obj, ak, sk) = setup_sweep_env("ar22-stop", "ar22stp", b"secret-ar22-stop").await;
  stage_bucket_aborted_uploads(&kv, &obj, (&ak, &sk), ("cancel-bkt", "k"), (260, 1)).await;
  let scans_at_pause = run_paused_sweep_and_stop(&kv, &obj).await;
  assert!(obj.delete_calls.get() == 1 && kv.scan_call_cnt() == scans_at_pause);
  assert_eq!(blob_count(&obj, 512).await, 259);
}

#[hio::test]
async fn ar22_01_sweep_corrupt_markers_discarded_and_some_bucket_uses_point_lookup() {
  let (kv, obj, ak, sk) = setup_sweep_env("ar22-cor", "ar22cor", b"secret-ar22-corrupt").await;
  stage_bucket_aborted_uploads(&kv, &obj, (&ak, &sk), ("cor-bkt", "u1"), (1, 1)).await;

  let (mut bad_up, mut bad_bkt, other_mk) = (
    cleanup_upload_all_range().0,
    cleanup_bucket_all_range().0,
    cleanup_bucket_key(777),
  );
  bad_up.extend_from_slice(&[0x00, 0x01]);
  bad_bkt.extend_from_slice(&[0x00, 0x01]);
  let rows = vec![
    (bad_up.clone(), vec![1]),
    (bad_bkt.clone(), vec![1]),
    (other_mk.clone(), vec![1]),
  ];
  put_kv_batches(&kv, rows).await;

  let bound2 = bind_test(kv.clone(), obj.clone(), None, Shutdown::new());
  let (scans0, store2) = (kv.scan_call_cnt(), bound2.store());
  assert_eq!(
    store2.sweep_pending_cleanups(Some(888)).await.expect("pt"),
    0
  );
  assert!(kv.scan_call_cnt() == scans0 + 1 && kv_get(&kv, &other_mk).await == Some(vec![1]));

  assert_eq!(sweep_ok!(store2), 2);
  assert!(kv_get(&kv, &bad_up).await.is_none() && kv_get(&kv, &bad_bkt).await.is_none());
  assert_drained(&kv, &obj, &other_mk, None).await;
}

#[hio::test]
async fn ar32_01_single_upload_300_parts_cancels_after_first_delete_and_preserves_marker() {
  let (kv, obj, ak, sk) = setup_sweep_env("ar32-300", "ar32300", b"secret-ar32-300parts").await;
  stage_bucket_aborted_uploads(&kv, &obj, (&ak, &sk), ("big-bkt", "obj300"), (1, 300)).await;

  let mk = kv_scan(&kv, cleanup_upload_all_range()).await[0]
    .key
    .clone();
  let _ = run_paused_sweep_and_stop(&kv, &obj).await;
  assert!(obj.delete_calls.get() == 1 && kv_get(&kv, &mk).await.is_some());
  assert_eq!(blob_count(&obj, 512).await, 299);

  let bound2 = bind_test(kv.clone(), obj.clone(), None, Shutdown::new());
  assert_eq!(sweep_ok!(bound2.store()), 1);
  assert_drained(&kv, &obj, &mk, None).await;
}

#[hio::test]
async fn ar32_01_rolling_cursor_advances_past_8192_failing_prefix_and_reclaims_tail() {
  let (kv, obj, ak, sk) = setup_sweep_env("ar32-cur", "ar32cur", b"secret-ar32-cursor").await;
  stage_bucket_aborted_uploads(&kv, &obj, (&ak, &sk), ("tail-bkt", "valid-tail"), (1, 1)).await;

  let tail_mk = kv_scan(&kv, cleanup_upload_all_range()).await[0]
    .key
    .clone();
  // 8246 = 266 * 31 (> 8192) lands the cursor cleanly on `tail_mk` after 266 rounds.
  seed_failing_upload_prefix(&kv, &obj, 8246, &tail_mk).await;
  let bound = bind_test(kv.clone(), obj.clone(), None, Shutdown::new());
  assert_eq!(sweep_err!(bound.store()), S3ErrCode::InvalidArgument);
  assert_eq!(blob_count(&obj, 64).await, 1);

  sweep_until_ok!(bound.store(), 300);
  assert_drained(&kv, &obj, &tail_mk, None).await;
  assert_eq!(sweep_err!(bound.store()), S3ErrCode::InvalidArgument);
}
