//! Unit and witness-RPC integration tests for `UL1_35` cross-node cluster drain barriers.

#![cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]

#[cfg(all(
  feature = "role-consensus",
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]
#[path = "ul1_35_cluster_drain_test/witness_rpc.rs"]
mod witness_rpc;

use anydb_srv::server::node_topo::drain_batch::{
  DrainBatchMachine, QueryDrainDecision, WireDrainBatchBeginReq, WireDrainBatchMemberId,
  WireDrainBatchPhase, WireDrainBatchReportReq,
};

#[test]
fn drain_batch_state_machine_requires_all_members_and_roundtrips_snapshot() {
  let mut sm = DrainBatchMachine::new();
  let begin_req = WireDrainBatchBeginReq {
    batch_id: 7,
    member_li: vec![
      WireDrainBatchMemberId {
        node_id: 1,
        incarnation: 10,
      },
      WireDrainBatchMemberId {
        node_id: 2,
        incarnation: 20,
      },
      WireDrainBatchMemberId {
        node_id: 3,
        incarnation: 30,
      },
    ],
    deadline_ms: 5_000,
    now_ms: 1_000,
  };
  let started = sm
    .apply_begin(&begin_req, |id| Some((id * 10, false)), |_| 0)
    .expect("begin cluster drain batch");
  assert!(started.found);
  assert_eq!(started.phase, WireDrainBatchPhase::Pending);
  assert_eq!(started.acked_cnt, 0);
  assert_eq!(started.total_cnt, 3);

  // Idempotent begin with matching members succeeds cleanly.
  let repeated = sm
    .apply_begin(&begin_req, |id| Some((id * 10, false)), |_| 0)
    .expect("idempotent repeat begin");
  assert_eq!(repeated, started);

  // First two reports keep batch Pending until the third arrives.
  let r1 = sm
    .apply_report(
      &WireDrainBatchReportReq {
        batch_id: 0,
        node_id: 1,
        incarnation: 10,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 0,
        now_ms: 1_100,
      },
      |_| None,
    )
    .expect("ack node 1");
  assert_eq!(r1.phase, WireDrainBatchPhase::Pending);
  assert_eq!(r1.acked_cnt, 1);

  // Already-acked member uses read-only reply on subsequent polls.
  assert!(matches!(
    sm.query_for_report(
      &WireDrainBatchReportReq {
        batch_id: 7,
        node_id: 1,
        incarnation: 10,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 100,
        now_ms: 1_150,
      },
      1_150,
    ),
    QueryDrainDecision::ReplyImmediate(ref resp) if resp.phase == WireDrainBatchPhase::Pending
  ));

  // Roundtrip pending batch across witness snapshot export/install.
  let snap = sm.export_snapshot();
  let mut restored = DrainBatchMachine::new();
  restored.install_snapshot(snap);

  let r2 = restored
    .apply_report(
      &WireDrainBatchReportReq {
        batch_id: 7,
        node_id: 2,
        incarnation: 20,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 0,
        now_ms: 1_200,
      },
      |_| None,
    )
    .expect("ack node 2");
  assert_eq!(r2.phase, WireDrainBatchPhase::Pending);
  assert_eq!(r2.acked_cnt, 2);

  let r3 = restored
    .apply_report(
      &WireDrainBatchReportReq {
        batch_id: 0,
        node_id: 3,
        incarnation: 30,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 0,
        now_ms: 1_300,
      },
      |_| None,
    )
    .expect("ack node 3");
  assert_eq!(r3.phase, WireDrainBatchPhase::Released);
  assert_eq!(r3.acked_cnt, 3);
  assert_eq!(r3.total_cnt, 3);
}

#[test]
fn drain_batch_rejects_stale_incarnation_and_invalid_batches() {
  let mut sm = DrainBatchMachine::new();
  assert!(
    sm.apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 0,
        member_li: vec![WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 1,
        }],
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| None,
      |_| 0,
    )
    .is_err()
  );
  assert!(
    sm.apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 1,
        member_li: Vec::new(),
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| None,
      |_| 0,
    )
    .is_err()
  );
  assert!(
    sm.apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 1,
        member_li: vec![WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 1,
        }],
        deadline_ms: 1_000,
        now_ms: 1_000,
      },
      |_| None,
      |_| 0,
    )
    .is_err()
  );
  assert!(
    sm.apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 1,
        member_li: vec![
          WireDrainBatchMemberId {
            node_id: 1,
            incarnation: 2,
          },
          WireDrainBatchMemberId {
            node_id: 1,
            incarnation: 2,
          },
        ],
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| None,
      |_| 0,
    )
    .is_err()
  );
  // Stale incarnation below hwm, unknown member, or mismatched view must be rejected.
  assert!(
    sm.apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 1,
        member_li: vec![WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 2,
        }],
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| Some((2, false)),
      |_| 3,
    )
    .is_err()
  );
  let unknown_err = sm
    .apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 1,
        member_li: vec![WireDrainBatchMemberId {
          node_id: 99,
          incarnation: 1,
        }],
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| None,
      |_| 0,
    )
    .expect_err("unknown member must be rejected");
  assert!(unknown_err.to_string().contains("unknown member 99"));

  let ok = sm
    .apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 9,
        member_li: vec![WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 5,
        }],
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| Some((5, false)),
      |_| 5,
    )
    .expect("valid begin");
  assert_eq!(ok.phase, WireDrainBatchPhase::Pending);

  // Overlapping distinct batch is rejected while pending.
  assert!(
    sm.apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 10,
        member_li: vec![WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 5,
        }],
        deadline_ms: 6_000,
        now_ms: 1_100,
      },
      |_| Some((5, false)),
      |_| 5,
    )
    .is_err()
  );

  // Non-member report yields found == false without blocking rolling shutdown.
  let non_member = WireDrainBatchReportReq {
    batch_id: 0,
    node_id: 99,
    incarnation: 1,
    flushed_ok: true,
    err: String::new(),
    wait_ms: 0,
    now_ms: 1_200,
  };
  assert!(matches!(
    sm.query_for_report(&non_member, 1_200),
    QueryDrainDecision::ReplyImmediate(ref r) if !r.found
  ));

  // Stale incarnation report is rejected both at preflight and apply.
  let stale = WireDrainBatchReportReq {
    batch_id: 9,
    node_id: 1,
    incarnation: 4,
    flushed_ok: true,
    err: String::new(),
    wait_ms: 0,
    now_ms: 1_200,
  };
  assert!(matches!(
    sm.query_for_report(&stale, 1_200),
    QueryDrainDecision::BadReq(_)
  ));
  assert!(sm.apply_report(&stale, |_| Some((5, false))).is_err());

  // Valid member ack releases batch; late stale report still fails.
  let released = sm
    .apply_report(
      &WireDrainBatchReportReq {
        batch_id: 9,
        node_id: 1,
        incarnation: 5,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 0,
        now_ms: 1_300,
      },
      |_| Some((5, false)),
    )
    .expect("release");
  assert_eq!(released.phase, WireDrainBatchPhase::Released);
  assert!(sm.apply_report(&stale, |_| Some((5, false))).is_err());
}

#[test]
fn drain_batch_fails_on_flush_error_member_loss_and_deadline() {
  // 1. Local flush error immediately fails the batch and preserves cause.
  let mut sm = DrainBatchMachine::new();
  sm.apply_begin(
    &WireDrainBatchBeginReq {
      batch_id: 1,
      member_li: vec![
        WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 1,
        },
        WireDrainBatchMemberId {
          node_id: 2,
          incarnation: 1,
        },
      ],
      deadline_ms: 5_000,
      now_ms: 1_000,
    },
    |_| Some((1, false)),
    |_| 0,
  )
  .expect("begin 1");
  let failed = sm
    .apply_report(
      &WireDrainBatchReportReq {
        batch_id: 1,
        node_id: 2,
        incarnation: 1,
        flushed_ok: false,
        err: String::from("usage target unavailable"),
        wait_ms: 0,
        now_ms: 1_200,
      },
      |_| None,
    )
    .expect("report fail");
  assert_eq!(failed.phase, WireDrainBatchPhase::Failed);
  assert!(failed.reason.contains("usage target unavailable"));

  // 2. Member down/rejoin transition fails pending batch.
  let mut sm2 = DrainBatchMachine::new();
  sm2
    .apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 2,
        member_li: vec![
          WireDrainBatchMemberId {
            node_id: 1,
            incarnation: 1,
          },
          WireDrainBatchMemberId {
            node_id: 2,
            incarnation: 1,
          },
        ],
        deadline_ms: 5_000,
        now_ms: 1_000,
      },
      |_| Some((1, false)),
      |_| 0,
    )
    .expect("begin 2");
  assert!(sm2.on_member_down_or_rejoin(2, 2));
  let cur2 = sm2.current_resp(2, 1, 1).expect("read cur2");
  assert_eq!(cur2.phase, WireDrainBatchPhase::Failed);
  assert!(cur2.reason.contains("member 2"));

  // 3. Deadline expiration exposes missing node ids.
  let mut sm3 = DrainBatchMachine::new();
  sm3
    .apply_begin(
      &WireDrainBatchBeginReq {
        batch_id: 3,
        member_li: vec![
          WireDrainBatchMemberId {
            node_id: 1,
            incarnation: 1,
          },
          WireDrainBatchMemberId {
            node_id: 2,
            incarnation: 1,
          },
        ],
        deadline_ms: 2_000,
        now_ms: 1_000,
      },
      |_| Some((1, false)),
      |_| 0,
    )
    .expect("begin 3");
  sm3
    .apply_report(
      &WireDrainBatchReportReq {
        batch_id: 3,
        node_id: 1,
        incarnation: 1,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 0,
        now_ms: 1_200,
      },
      |_| None,
    )
    .expect("ack node 1");
  let expired = sm3.expire_if_due(3, 2_000).expect("expired");
  assert_eq!(expired.phase, WireDrainBatchPhase::Failed);
  assert!(expired.reason.contains("2"));
}

#[test]
fn drain_batch_repeat_begin_preserves_terminal_phase_and_rejects_member_drift() {
  let mut sm = DrainBatchMachine::new();
  let members = vec![
    WireDrainBatchMemberId {
      node_id: 1,
      incarnation: 1,
    },
    WireDrainBatchMemberId {
      node_id: 2,
      incarnation: 1,
    },
  ];
  let begin = WireDrainBatchBeginReq {
    batch_id: 41,
    member_li: members.clone(),
    deadline_ms: 5_000,
    now_ms: 1_000,
  };
  assert_eq!(
    sm.apply_begin(&begin, |_| Some((1, false)), |_| 0)
      .expect("begin")
      .phase,
    WireDrainBatchPhase::Pending
  );
  for node_id in [1, 2] {
    sm.apply_report(
      &WireDrainBatchReportReq {
        batch_id: 41,
        node_id,
        incarnation: 1,
        flushed_ok: true,
        err: String::new(),
        wait_ms: 0,
        now_ms: 1_100,
      },
      |_| None,
    )
    .expect("ack member");
  }
  let repeated = sm
    .apply_begin(&begin, |_| Some((1, false)), |_| 0)
    .expect("repeat released batch");
  assert_eq!(repeated.phase, WireDrainBatchPhase::Released);
  assert_eq!(repeated.acked_cnt, 2);

  let drifted = WireDrainBatchBeginReq {
    batch_id: 41,
    member_li: vec![WireDrainBatchMemberId {
      node_id: 1,
      incarnation: 2,
    }],
    deadline_ms: 9_000,
    now_ms: 1_200,
  };
  assert!(
    sm.apply_begin(&drifted, |_| Some((1, false)), |_| 0)
      .is_err()
  );

  // Member loss after release still invalidates the barrier instead of
  // letting peers tear down with an old confirmation.
  let mut sm2 = DrainBatchMachine::new();
  sm2
    .apply_begin(&begin, |_| Some((1, false)), |_| 0)
    .expect("begin second");
  for node_id in [1, 2] {
    sm2
      .apply_report(
        &WireDrainBatchReportReq {
          batch_id: 41,
          node_id,
          incarnation: 1,
          flushed_ok: true,
          err: String::new(),
          wait_ms: 0,
          now_ms: 1_100,
        },
        |_| None,
      )
      .expect("ack second");
  }
  assert!(sm2.on_member_down_or_rejoin(2, 2));
  let failed = sm2.current_resp(41, 1, 1).expect("released member view");
  assert_eq!(failed.phase, WireDrainBatchPhase::Failed);
  assert!(failed.reason.contains("member 2"));
}

#[test]
fn drain_batch_wildcard_probe_ignores_newer_incarnation_and_rejects_older() {
  let mut sm = DrainBatchMachine::new();
  sm.apply_begin(
    &WireDrainBatchBeginReq {
      batch_id: 77,
      member_li: vec![WireDrainBatchMemberId {
        node_id: 1,
        incarnation: 2,
      }],
      deadline_ms: 8_000,
      now_ms: 1_000,
    },
    |_| Some((2, false)),
    |_| 0,
  )
  .expect("begin inc 2 batch");

  let newer_wildcard = WireDrainBatchReportReq {
    batch_id: 0,
    node_id: 1,
    incarnation: 3,
    flushed_ok: true,
    err: String::new(),
    wait_ms: 0,
    now_ms: 1_100,
  };
  assert!(matches!(
    sm.query_for_report(&newer_wildcard, 1_100),
    QueryDrainDecision::ReplyImmediate(ref r) if !r.found
  ));
  assert!(!sm.apply_report(&newer_wildcard, |_| None).unwrap().found);
  assert!(!sm.current_resp(0, 1, 3).unwrap().found);

  // Explicit batch id mismatch must still fail with stale incarnation.
  let explicit_mismatch = WireDrainBatchReportReq {
    batch_id: 77,
    ..newer_wildcard.clone()
  };
  assert!(matches!(
    sm.query_for_report(&explicit_mismatch, 1_100),
    QueryDrainDecision::BadReq(_)
  ));
  assert!(sm.apply_report(&explicit_mismatch, |_| None).is_err());
  assert!(sm.current_resp(77, 1, 3).is_err());

  // Wildcard probe from an older incarnation must still be rejected.
  let older_wildcard = WireDrainBatchReportReq {
    batch_id: 0,
    incarnation: 1,
    ..newer_wildcard
  };
  assert!(matches!(
    sm.query_for_report(&older_wildcard, 1_100),
    QueryDrainDecision::BadReq(_)
  ));
  assert!(sm.apply_report(&older_wildcard, |_| None).is_err());
  assert!(sm.current_resp(0, 1, 1).is_err());

  // Also remains non-matching after batch transitions to Failed on rejoin.
  assert!(sm.on_member_down_or_rejoin(1, 3));
  let after_rejoin = WireDrainBatchReportReq {
    batch_id: 0,
    incarnation: 3,
    ..older_wildcard
  };
  assert!(matches!(
    sm.query_for_report(&after_rejoin, 1_200),
    QueryDrainDecision::ReplyImmediate(ref r) if !r.found
  ));
  assert!(!sm.apply_report(&after_rejoin, |_| None).unwrap().found);
  assert!(!sm.current_resp(0, 1, 3).unwrap().found);
}
