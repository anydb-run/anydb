//! Integration tests for `VK3_40`: resource-scoped client-side caching invalidation.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead};
use anydb_valkey_engine::{
  Access,
  tracking::{
    CachingMode, KeyScope, ParsedTracking, RecordOutcome, ResourceScope, TrackingCmd,
    TrackingError, TrackingFrame, TrackingHandle, TrackingHub, TrackingLimits, TrackingStats,
    is_client_tracking_cmd, parse_caching, parse_tracking, run_cmd, tracking_info_reply,
  },
};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, RespVersion, put_reply_frame};
use hio_buf::LocalBufMut;

type TestResult = Result<(), Box<dyn Error>>;

fn access(read: bool, prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read,
    write: true,
    script: false,
    replica: false,
  }
}

fn full_access() -> Access {
  access(true, b"")
}

fn prefix_access(prefix: &[u8]) -> Access {
  access(true, prefix)
}

fn write_only_access() -> Access {
  access(false, b"")
}

fn track(h: &TrackingHandle, p: &[&[u8]]) -> Result<Reply, TrackingError> {
  run_cmd(h, TrackingCmd::Tracking, &args(p))
}

fn cache(h: &TrackingHandle, m: &[u8]) -> Result<Reply, TrackingError> {
  run_cmd(h, TrackingCmd::Caching, &args(&[m]))
}

fn parse_t(p: &[&[u8]]) -> Result<ParsedTracking, TrackingError> {
  parse_tracking(&args(p))
}

fn reg(h: &TrackingHub, r: ResourceScope, s: KeyScope) -> Result<TrackingHandle, TrackingError> {
  h.register(r, s, &full_access())
}

fn rec(h: &TrackingHandle, s: &KeyScope, k: &[u8]) -> RecordOutcome {
  assert!(h.begin_read_cmd());
  h.record_read_key(s, k)
}

fn info_has(h: &TrackingHandle, flag: &[u8]) -> Result<bool, Box<dyn Error>> {
  let bytes = reply_bytes(&tracking_info_reply(&h.tracking_info()), RespVersion::Resp2)?;
  Ok(bytes.windows(flag.len()).any(|w| w == flag))
}

fn scope(org: u64, org_gen: u64, space: u8, db: u64) -> KeyScope {
  KeyScope::from_head(ValkeyDbHead::new(OrgId::new(org), org_gen, space, db))
}

fn res(org: u64, id: u64) -> ResourceScope {
  ResourceScope::from_ids(OrgId::new(org), DatabaseId::new(id))
}

fn args<'a>(parts: &[&'a [u8]]) -> Vec<CmdArg<'a>> {
  parts.iter().copied().map(CmdArg::Borrowed).collect()
}

fn drain_bytes(handle: &TrackingHandle, version: RespVersion) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut out = LocalBufMut::new();
  let _ = handle.drain_into(&mut out, version)?;
  Ok(out.as_slice().to_vec())
}

fn reply_bytes(reply: &Reply, version: RespVersion) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut out = LocalBufMut::new();
  put_reply_frame(&mut out, &reply.as_frame(version), version)?;
  Ok(out.as_slice().to_vec())
}

#[test]
fn cmd_resolve_matches_valkey_922_arities() {
  assert!(is_client_tracking_cmd(b"CLIENT", Some(b"CACHING")));
  assert!(is_client_tracking_cmd(b"client", Some(b"getredir")));
  assert!(is_client_tracking_cmd(b"CLIENT", Some(b"TRACKING")));
  assert!(is_client_tracking_cmd(b"CLIENT", Some(b"TRACKINGINFO")));
  assert!(!is_client_tracking_cmd(b"CLIENT", Some(b"UNBLOCK")));
  assert!(!is_client_tracking_cmd(b"GET", None));

  let ok_cases = [
    (b"CACHING".as_slice(), 2, TrackingCmd::Caching),
    (b"GETREDIR", 1, TrackingCmd::GetRedir),
    (b"TRACKINGINFO", 1, TrackingCmd::TrackingInfo),
    (b"TRACKING", 2, TrackingCmd::Tracking),
    (b"TRACKING", 7, TrackingCmd::Tracking),
  ];
  for (sub, argc, want) in ok_cases {
    assert_eq!(TrackingCmd::resolve(b"CLIENT", Some(sub), argc), Ok(want));
  }
  let bad_cases = [
    (b"CACHING".as_slice(), 1),
    (b"CACHING", 3),
    (b"GETREDIR", 2),
    (b"TRACKINGINFO", 2),
    (b"TRACKING", 1),
  ];
  for (sub, argc) in bad_cases {
    assert!(TrackingCmd::resolve(b"CLIENT", Some(sub), argc).is_err());
  }
}

#[test]
fn parse_tracking_and_caching_cover_defaults_repeats_and_illegal_combos() -> TestResult {
  assert_eq!(parse_t(&[b"OFF"])?, ParsedTracking::Off);
  assert_eq!(
    parse_t(&[b"on"])?,
    ParsedTracking::On {
      redirect_id: None,
      bcast: false,
      optin: false,
      optout: false,
      noloop: false,
      prefixes: Vec::new(),
    }
  );
  assert_eq!(
    parse_t(&[
      b"ON",
      b"BCAST",
      b"PREFIX",
      b"user:",
      b"PREFIX",
      b"order:",
      b"NOLOOP",
      b"REDIRECT",
      b"42"
    ])?,
    ParsedTracking::On {
      redirect_id: Some(42),
      bcast: true,
      optin: false,
      optout: false,
      noloop: true,
      prefixes: vec![b"user:".to_vec(), b"order:".to_vec()],
    }
  );

  // Repeated overlapping prefixes must fail with Valkey's exact error wording.
  let overlap = parse_t(&[b"ON", b"BCAST", b"PREFIX", b"p:", b"PREFIX", b"p:sub:"]);
  assert!(matches!(overlap, Err(TrackingError::PrefixOverlap { .. })));
  if let Err(err) = overlap {
    assert_eq!(
      err.to_wire_bytes(),
      b"ERR Prefix 'p:sub:' overlaps with an existing prefix 'p:'. Prefixes for a single client must not overlap."
    );
  }
  assert!(matches!(
    parse_t(&[b"ON", b"BCAST", b"PREFIX", b"p:", b"PREFIX", b"p:"]),
    Err(TrackingError::PrefixOverlap { .. })
  ));
  assert!(matches!(
    parse_t(&[b"ON", b"BCAST", b"PREFIX", b"", b"PREFIX", b"a:"]),
    Err(TrackingError::PrefixOverlap { .. })
  ));

  // Mutually exclusive / incompatible option combinations.
  type TrackingErrCase<'a> = (&'a [&'a [u8]], TrackingError);
  let err_cases: [TrackingErrCase<'_>; 10] = [
    (&[b"ON", b"OPTIN", b"OPTOUT"], TrackingError::OptinAndOptout),
    (
      &[b"ON", b"BCAST", b"OPTIN"],
      TrackingError::BcastIncompatible,
    ),
    (
      &[b"ON", b"BCAST", b"OPTOUT"],
      TrackingError::BcastIncompatible,
    ),
    (
      &[b"ON", b"PREFIX", b"p:"],
      TrackingError::PrefixRequiresBcast,
    ),
    (&[b"ON", b"REDIRECT", b"abc"], TrackingError::RedirectInt),
    (&[b"ON", b"REDIRECT"], TrackingError::Syntax),
    (&[b"ON", b"PREFIX"], TrackingError::Syntax),
    (&[b"ON", b"UNKNOWN"], TrackingError::Syntax),
    (&[b"MAYBE"], TrackingError::Syntax),
    (&[], TrackingError::Syntax),
  ];
  for (argv, want) in err_cases {
    assert_eq!(parse_t(argv), Err(want));
  }

  // CLIENT CACHING argument validation.
  assert_eq!(parse_caching(&args(&[b"YES"]))?, CachingMode::Yes);
  assert_eq!(parse_caching(&args(&[b"no"]))?, CachingMode::No);
  assert_eq!(
    parse_caching(&args(&[b"TRUE"])),
    Err(TrackingError::CachingArg)
  );
  for argv in [
    [].as_slice(),
    [b"YES".as_slice(), b"NO".as_slice()].as_slice(),
  ] {
    assert_eq!(parse_caching(&args(argv)), Err(TrackingError::Syntax));
  }
  Ok(())
}

#[test]
fn tracking_off_has_zero_registration_and_zero_overhead() -> TestResult {
  let hub = TrackingHub::default();
  let s = scope(1, 10, VALKEY_SPACE_IDENTITY, 0);
  let r = res(1, 10);
  let c = hub.register(r, s, &full_access())?;

  assert!(!hub.has_active_trackers());
  assert_eq!(c.get_redir(), -1);
  assert!(!c.begin_read_cmd());
  assert_eq!(c.record_read_key(&s, b"k1"), RecordOutcome::Skipped);
  assert_eq!(hub.stats().tracked_keys, 0);
  assert_eq!(hub.stats().active_tracking, 0);
  assert_eq!(hub.stats().scopes, 0);

  let mut inv = hub.begin_commit(s, Some(c.client_id()));
  assert!(!inv.is_active());
  inv.record_key(b"k1");
  let outcome = inv.commit();
  assert_eq!(outcome.clients_notified, 0);
  assert_eq!(c.pending_len(), 0);

  // CLIENT CACHING is rejected when tracking is OFF.
  assert_eq!(cache(&c, b"YES"), Err(TrackingError::CachingMode));
  Ok(())
}

#[test]
fn normal_mode_tracks_once_and_resp_encodes_info_and_push() -> TestResult {
  let hub = TrackingHub::default();
  let r = res(1, 1);
  let s = scope(1, 1, VALKEY_SPACE_IDENTITY, 0);
  let reader = hub.register(r, s, &full_access())?;
  let writer = hub.register(r, s, &full_access())?;

  assert_eq!(track(&reader, &[b"ON"])?, Reply::status(b"OK"));
  assert_eq!(
    run_cmd(&reader, TrackingCmd::GetRedir, &[])?,
    Reply::Integer(0)
  );
  assert_eq!(cache(&reader, b"YES"), Err(TrackingError::CachingMode));

  // Verify RESP3 map and RESP2 flat array encodings for TRACKINGINFO.
  let info = tracking_info_reply(&reader.tracking_info());
  assert_eq!(
    reply_bytes(&info, RespVersion::Resp3)?,
    b"%3\r\n$5\r\nflags\r\n~1\r\n$2\r\non\r\n$8\r\nredirect\r\n:0\r\n$8\r\nprefixes\r\n*0\r\n"
  );
  assert_eq!(
    reply_bytes(&info, RespVersion::Resp2)?,
    b"*6\r\n$5\r\nflags\r\n*1\r\n$2\r\non\r\n$8\r\nredirect\r\n:0\r\n$8\r\nprefixes\r\n*0\r\n"
  );

  assert!(reader.begin_read_cmd());
  assert_eq!(
    reader.record_read_keys(&s, &[b"k1", b"k2", b"k1"]),
    RecordOutcome::Recorded(2)
  );
  assert_eq!(hub.stats().tracked_keys, 2);

  // Duplicate keys in one write commit are deduplicated per destination.
  let mut inv = hub.begin_commit(s, Some(writer.client_id()));
  inv.record_key(b"k1");
  inv.record_key(b"k2");
  inv.record_key(b"k1");
  let out = inv.commit();
  assert_eq!(out.clients_notified, 1);

  assert_eq!(
    drain_bytes(&reader, RespVersion::Resp3)?,
    b">2\r\n$10\r\ninvalidate\r\n*2\r\n$2\r\nk1\r\n$2\r\nk2\r\n"
  );
  // After invalidation, normal-mode entries are consumed.
  assert_eq!(hub.stats().tracked_keys, 0);
  let second = hub.invalidate_keys(&s, &[b"k1"], Some(writer.client_id()));
  assert_eq!(second.clients_notified, 0);
  Ok(())
}

#[test]
fn bcast_mode_supports_multiple_prefixes_defaults_and_access_grants() -> TestResult {
  let hub = TrackingHub::default();
  let r = res(1, 2);
  let s = scope(1, 2, VALKEY_SPACE_IDENTITY, 0);
  let c_multi = hub.register(r, s, &full_access())?;
  let c_scoped = hub.register(r, s, &prefix_access(b"tenant:"))?;

  // Explicit repeated PREFIX groups.
  track(
    &c_multi,
    &[b"ON", b"BCAST", b"PREFIX", b"a:", b"PREFIX", b"b:"],
  )?;
  // Default BCAST under prefix-restricted access scopes to access.prefix.
  track(&c_scoped, &[b"ON", b"BCAST"])?;
  // Out-of-grant explicit PREFIX is denied.
  assert_eq!(
    track(&c_scoped, &[b"ON", b"BCAST", b"PREFIX", b"other:"]),
    Err(TrackingError::Denied)
  );
  // CLIENT CACHING is rejected in BCAST mode.
  assert_eq!(cache(&c_multi, b"YES"), Err(TrackingError::CachingMode));

  // Read keys are never inserted in BCAST mode.
  assert!(!c_multi.begin_read_cmd());
  assert_eq!(c_multi.record_read_key(&s, b"a:1"), RecordOutcome::Skipped);
  assert_eq!(hub.stats().tracked_keys, 0);

  hub.invalidate_keys(&s, &[b"a:1", b"b:2", b"c:3", b"tenant:9"], None);
  assert_eq!(
    drain_bytes(&c_multi, RespVersion::Resp2)?,
    b"*2\r\n$10\r\ninvalidate\r\n*2\r\n$3\r\na:1\r\n$3\r\nb:2\r\n"
  );
  assert_eq!(
    drain_bytes(&c_scoped, RespVersion::Resp2)?,
    b"*2\r\n$10\r\ninvalidate\r\n*1\r\n$8\r\ntenant:9\r\n"
  );

  // Broadcast registrations persist across invalidations.
  hub.invalidate_keys(&s, &[b"b:9"], None);
  assert_eq!(c_multi.pending_len(), 1);
  Ok(())
}

#[test]
fn optin_and_optout_apply_only_to_next_command() -> TestResult {
  let hub = TrackingHub::default();
  let r = res(1, 3);
  let s = scope(1, 3, VALKEY_SPACE_IDENTITY, 0);
  let (optin, optout) = (reg(&hub, r, s)?, reg(&hub, r, s)?);
  track(&optin, &[b"ON", b"OPTIN"])?;
  track(&optout, &[b"ON", b"OPTOUT"])?;

  // OPTIN: default off, YES enables next command only.
  assert!(!optin.begin_read_cmd());
  cache(&optin, b"YES")?;
  assert_eq!(optin.tracking_info().caching_override, Some(true));
  assert_eq!(rec(&optin, &s, b"k_in"), RecordOutcome::Recorded(1));
  assert!(!optin.begin_read_cmd());

  // OPTIN: YES followed by NO cancels opt-in.
  cache(&optin, b"YES")?;
  cache(&optin, b"NO")?;
  assert!(!optin.begin_read_cmd());

  // OPTOUT: default on, NO skips next command only.
  assert_eq!(rec(&optout, &s, b"k_out_1"), RecordOutcome::Recorded(1));
  cache(&optout, b"NO")?;
  assert_eq!(optout.tracking_info().caching_override, Some(false));
  assert!(!optout.begin_read_cmd());
  assert_eq!(rec(&optout, &s, b"k_out_2"), RecordOutcome::Recorded(1));

  // Non-read command clears pending caching flag.
  cache(&optin, b"YES")?;
  optin.consume_caching_flag();
  assert!(!optin.begin_read_cmd());
  Ok(())
}

#[test]
fn noloop_excludes_self_but_not_others_or_external_nodes() -> TestResult {
  let hub = TrackingHub::default();
  let r = res(1, 4);
  let s = scope(1, 4, VALKEY_SPACE_IDENTITY, 0);
  let (c1, c2) = (reg(&hub, r, s)?, reg(&hub, r, s)?);
  track(&c1, &[b"ON", b"NOLOOP"])?;
  track(&c2, &[b"ON", b"BCAST", b"NOLOOP"])?;
  assert_eq!(rec(&c1, &s, b"x"), RecordOutcome::Recorded(1));

  // Self write from c1 skips c1 but notifies c2.
  hub.invalidate_keys(&s, &[b"x"], Some(c1.client_id()));
  assert_eq!((c1.pending_len(), c2.pending_len()), (0, 1));
  let _ = c2.pop_frame();

  // c1's normal entry remained tracked so a write from c2 invalidates c1.
  hub.invalidate_keys(&s, &[b"x"], Some(c2.client_id()));
  assert_eq!((c1.pending_len(), c2.pending_len()), (1, 0));
  let _ = c1.pop_frame();

  // External cross-node write invalidates even NOLOOP clients.
  assert_eq!(rec(&c1, &s, b"y"), RecordOutcome::Recorded(1));
  hub.invalidate_keys_external(&s, &[b"y"]);
  assert_eq!((c1.pending_len(), c2.pending_len()), (1, 1));
  Ok(())
}

#[test]
fn redirect_is_resource_scoped_and_disconnect_marks_broken_redirect() -> TestResult {
  let hub = TrackingHub::default();
  let r1 = res(1, 10);
  let r2 = res(2, 10);
  let s1 = scope(1, 10, VALKEY_SPACE_IDENTITY, 0);
  let s2 = scope(2, 10, VALKEY_SPACE_IDENTITY, 0);
  let s_db1 = scope(1, 10, VALKEY_SPACE_IDENTITY, 1);
  let s_rep = scope(1, 10, VALKEY_SPACE_ROTATION, 0);

  let tracker = reg(&hub, r1, s1)?;
  let target = reg(&hub, r1, s1)?;
  let other_tenant = reg(&hub, r2, s2)?;
  let write_only = hub.register(r1, s1, &write_only_access())?;

  // Cross-tenant, non-existent, <= 0, and write-only targets are rejected.
  for bad in [
    other_tenant.client_id() as i64,
    999_999,
    0,
    -5,
    write_only.client_id() as i64,
  ] {
    let raw = bad.to_string();
    assert_eq!(
      track(&tracker, &[b"ON", b"REDIRECT", raw.as_bytes()]),
      Err(TrackingError::RedirectMissing)
    );
  }
  assert_eq!(tracker.get_redir(), -1);

  let target_id = target.client_id();
  let target_str = target_id.to_string();
  track(&tracker, &[b"ON", b"REDIRECT", target_str.as_bytes()])?;
  assert_eq!(tracker.get_redir(), target_id as i64);
  assert_eq!(rec(&tracker, &s1, b"k"), RecordOutcome::Recorded(1));

  // Mutations in db 1 or replica space do not invalidate db 0 primary.
  hub.invalidate_keys(&s_db1, &[b"k"], None);
  hub.invalidate_keys(&s_rep, &[b"k"], None);
  assert_eq!(target.pending_len(), 0);

  // Valid mutation pushes to redirect target, not tracker.
  hub.invalidate_keys(&s1, &[b"k"], None);
  assert_eq!((tracker.pending_len(), target.pending_len()), (0, 1));
  let _ = target.pop_frame();

  // Re-track, then disconnect redirect target.
  assert_eq!(rec(&tracker, &s1, b"k2"), RecordOutcome::Recorded(1));
  drop(target);

  assert!(tracker.tracking_info().broken_redirect);
  assert_eq!(tracker.get_redir(), target_id as i64);
  assert_eq!(hub.stats().tracked_keys, 0);
  assert_eq!(
    drain_bytes(&tracker, RespVersion::Resp3)?,
    b">2\r\n$10\r\ninvalidate\r\n_\r\n"
  );

  // Reconfiguring clears broken_redirect.
  track(&tracker, &[b"OFF"])?;
  assert!(!tracker.tracking_info().broken_redirect);
  assert_eq!(tracker.get_redir(), -1);
  Ok(())
}

#[test]
fn rollback_emits_nothing_and_scope_or_resource_flush_invalidates_all() -> TestResult {
  let hub = TrackingHub::default();
  let r = res(1, 5);
  let s = scope(1, 5, VALKEY_SPACE_IDENTITY, 0);
  let (c, bc) = (reg(&hub, r, s)?, reg(&hub, r, s)?);
  track(&c, &[b"ON"])?;
  track(&bc, &[b"ON", b"BCAST"])?;
  assert_eq!(rec(&c, &s, b"k"), RecordOutcome::Recorded(1));

  // Rolled-back transaction emits zero pushes and keeps entries intact.
  let mut inv = hub.begin_commit(s, None);
  inv.record_key(b"k");
  inv.rollback();
  assert_eq!((c.pending_len(), bc.pending_len()), (0, 0));
  assert_eq!(hub.stats().tracked_keys, 1);

  // Dropped uncommitted guard also emits zero pushes.
  let mut inv = hub.begin_commit(s, None);
  inv.record_flush_scope();
  drop(inv);
  assert_eq!((c.pending_len(), bc.pending_len()), (0, 0));

  // Committed scope flush emits invalidate(null) to both normal and bcast clients.
  let mut inv = hub.begin_commit(s, None);
  inv.record_flush_scope();
  inv.commit();
  assert_eq!(
    drain_bytes(&c, RespVersion::Resp2)?,
    b"*2\r\n$10\r\ninvalidate\r\n*-1\r\n"
  );
  assert_eq!(
    drain_bytes(&bc, RespVersion::Resp3)?,
    b">2\r\n$10\r\ninvalidate\r\n_\r\n"
  );
  assert_eq!(hub.stats().tracked_keys, 0);

  // Cross-node resource invalidation clears tracked keys and notifies active trackers.
  assert_eq!(rec(&c, &s, b"k_res"), RecordOutcome::Recorded(1));
  hub.invalidate_resource(&r);
  assert_eq!(c.pop_frame(), Some(TrackingFrame::All));
  assert_eq!(bc.pop_frame(), Some(TrackingFrame::All));
  assert_eq!(hub.stats().tracked_keys, 0);
  Ok(())
}

#[test]
fn overflow_invalidates_whole_set_and_drop_leaves_zero_state() -> TestResult {
  let limits = TrackingLimits {
    max_clients_global: 8,
    max_clients_per_resource: 8,
    max_tracked_keys_global: 4,
    max_tracked_keys_per_scope: 3,
    max_keys_per_client: 2,
    max_prefixes_per_client: 2,
    max_queue_msgs: 2,
    max_queue_bytes: 128,
  };
  let hub = TrackingHub::new(limits);
  let r = res(1, 9);
  let s = scope(1, 9, VALKEY_SPACE_IDENTITY, 0);
  let c1 = hub.register(r, s, &full_access())?;
  let c2 = hub.register(r, s, &full_access())?;

  track(&c1, &[b"ON"])?;
  track(&c2, &[b"ON"])?;

  // Per-client overflow clears c1's tracked set and pushes invalidate(null).
  assert!(c1.begin_read_cmd());
  assert_eq!(
    c1.record_read_keys(&s, &[b"a", b"b"]),
    RecordOutcome::Recorded(2)
  );
  assert!(c1.begin_read_cmd());
  assert_eq!(c1.record_read_key(&s, b"c"), RecordOutcome::ClientOverflow);
  assert_eq!(c1.pop_frame(), Some(TrackingFrame::All));
  assert_eq!(hub.stats().tracked_keys, 0);

  // Per-scope overflow flushes the whole scope and notifies both clients.
  assert!(c1.begin_read_cmd());
  assert_eq!(
    c1.record_read_keys(&s, &[b"k1", b"k2"]),
    RecordOutcome::Recorded(2)
  );
  assert!(c2.begin_read_cmd());
  assert_eq!(c2.record_read_key(&s, b"k3"), RecordOutcome::Recorded(1));
  assert!(c2.begin_read_cmd());
  assert_eq!(c2.record_read_key(&s, b"k4"), RecordOutcome::ScopeOverflow);
  assert_eq!(c1.pop_frame(), Some(TrackingFrame::All));
  assert_eq!(c2.pop_frame(), Some(TrackingFrame::All));
  assert_eq!(hub.stats().tracked_keys, 0);

  // Push-queue overflow coalesces queued frames into a single TrackingFrame::All.
  let bc = hub.register(r, s, &full_access())?;
  track(&bc, &[b"ON", b"BCAST"])?;
  hub.invalidate_keys(&s, &[b"m1"], None);
  hub.invalidate_keys(&s, &[b"m2"], None);
  let over = hub.invalidate_keys(&s, &[b"m3"], None);
  assert_eq!(over.coalesced_all, 1);
  assert!(bc.is_all_invalidated());
  assert_eq!(bc.pop_frame(), Some(TrackingFrame::All));
  assert_eq!(bc.pending_len(), 0);

  // Disconnecting every client leaves zero residual entries in the hub.
  drop(c1);
  drop(c2);
  drop(bc);
  assert!(!hub.has_active_trackers());
  assert_eq!(hub.stats(), TrackingStats::default());
  Ok(())
}

#[test]
fn update_access_and_scope_migration() -> TestResult {
  let (hub, r) = (TrackingHub::default(), res(1, 12));
  let s1 = scope(1, 12, VALKEY_SPACE_IDENTITY, 0);
  let s2 = scope(1, 12, VALKEY_SPACE_IDENTITY, 1);
  let (c_read, c_pref, c_bc) = (reg(&hub, r, s1)?, reg(&hub, r, s1)?, reg(&hub, r, s1)?);
  track(&c_read, &[b"ON"])?;
  track(&c_pref, &[b"ON"])?;
  track(&c_bc, &[b"ON", b"BCAST", b"PREFIX", b"a:"])?;
  assert_eq!(rec(&c_pref, &s1, b"x"), RecordOutcome::Recorded(1));
  assert_eq!(
    c_read.update_access(&write_only_access()).clients_notified,
    1
  );
  assert_eq!(c_read.get_redir(), -1);
  assert_eq!(c_read.pop_frame(), Some(TrackingFrame::All));
  c_pref.update_access(&prefix_access(b"a:"));
  assert_eq!(hub.stats().tracked_keys, 0);
  assert_eq!(c_pref.pop_frame(), Some(TrackingFrame::All));
  c_bc.update_access(&prefix_access(b"z:"));
  assert_eq!((c_bc.get_redir(), hub.stats().bcast_scopes), (-1, 0));
  assert_eq!(c_bc.pop_frame(), Some(TrackingFrame::All));

  // Redirect targets with tracking OFF still break dependents on tighten.
  let (t_read, t_pref) = (reg(&hub, r, s1)?, reg(&hub, r, s1)?);
  let (src_r, src_p) = (reg(&hub, r, s1)?, reg(&hub, r, s1)?);
  let (ir, ip) = (
    t_read.client_id().to_string(),
    t_pref.client_id().to_string(),
  );
  track(&src_r, &[b"ON", b"REDIRECT", ir.as_bytes()])?;
  track(&src_p, &[b"ON", b"BCAST", b"REDIRECT", ip.as_bytes()])?;
  assert_eq!(rec(&src_r, &s1, b"k"), RecordOutcome::Recorded(1));
  t_read.update_access(&write_only_access());
  assert!(src_r.tracking_info().broken_redirect);
  assert_eq!(
    (hub.stats().tracked_keys, src_r.pop_frame()),
    (0, Some(TrackingFrame::All))
  );
  t_pref.update_access(&prefix_access(b"sub:"));
  assert!(src_p.tracking_info().broken_redirect);
  assert_eq!(
    (hub.stats().bcast_scopes, src_p.pop_frame()),
    (0, Some(TrackingFrame::All))
  );

  // SELECT scope migration moves bcast_by_scope and removes empty bucket.
  c_bc.update_access(&full_access());
  track(&c_bc, &[b"ON", b"BCAST"])?;
  c_bc.update_scope(s2);
  hub.invalidate_keys(&s1, &[b"k"], None);
  assert_eq!((hub.stats().bcast_scopes, c_bc.pending_len()), (1, 0));
  hub.invalidate_keys(&s2, &[b"k"], None);
  assert_eq!(c_bc.pending_len(), 1);
  Ok(())
}

#[test]
fn queue_byte_budget_and_overflow_sentinel() -> TestResult {
  let (all_b, r, s, fa) = (
    TrackingFrame::All.budget_bytes(),
    res(1, 13),
    scope(1, 13, VALKEY_SPACE_IDENTITY, 0),
    full_access(),
  );
  let h1 = TrackingHub::new(TrackingLimits {
    max_queue_bytes: all_b,
    ..TrackingLimits::default()
  });
  let c1 = h1.register(r, s, &fa)?;
  track(&c1, &[b"ON", b"BCAST"])?;
  assert_eq!(
    (
      h1.invalidate_keys(&s, &[b"very_long_key"], None)
        .coalesced_all,
      c1.pop_frame()
    ),
    (1, Some(TrackingFrame::All))
  );
  let h2 = TrackingHub::new(TrackingLimits {
    max_queue_bytes: all_b - 1,
    ..TrackingLimits::default()
  });
  let c2 = h2.register(r, s, &fa)?;
  track(&c2, &[b"ON", b"BCAST"])?;
  let (o1, o2) = (
    h2.invalidate_keys(&s, &[b"k"], None),
    h2.invalidate_keys(&s, &[b"k2"], None),
  );
  assert_eq!(
    (o1.queue_overflowed, o2.queue_overflowed, o2.coalesced_all),
    (1, 1, 0)
  );
  assert!(
    c2.is_overflowed()
      && drain_bytes(&c2, RespVersion::Resp3)? == b">2\r\n$10\r\ninvalidate\r\n_\r\n"
      && !c2.is_overflowed()
  );
  Ok(())
}

#[test]
fn limits_preserve_config_and_info_flags() -> TestResult {
  let lim = TrackingLimits {
    max_clients_global: 3,
    max_clients_per_resource: 2,
    max_tracked_keys_global: 2,
    max_tracked_keys_per_scope: 5,
    max_keys_per_client: 5,
    max_prefixes_per_client: 1,
    ..TrackingLimits::default()
  };
  let (hub, r1, r2, fa) = (TrackingHub::new(lim), res(1, 1), res(1, 2), full_access());
  let (s1, s2) = (
    scope(1, 1, VALKEY_SPACE_IDENTITY, 0),
    scope(1, 2, VALKEY_SPACE_IDENTITY, 0),
  );
  let (c1, c2) = (hub.register(r1, s1, &fa)?, hub.register(r1, s1, &fa)?);
  assert_eq!(
    hub.register(r1, s1, &fa).err(),
    Some(TrackingError::LimitExceeded)
  );
  let c3 = hub.register(r2, s2, &write_only_access())?;
  assert_eq!(
    (hub.register(r2, s2, &fa).err(), track(&c3, &[b"ON"])),
    (
      Some(TrackingError::LimitExceeded),
      Err(TrackingError::Denied)
    )
  );
  track(&c1, &[b"ON"])?;
  track(&c2, &[b"ON"])?;
  c2.update_scope(s2);
  assert!(
    c1.begin_read_cmd() && c1.record_read_keys(&s1, &[b"a", b"b"]) == RecordOutcome::Recorded(2)
  );
  assert!(c2.begin_read_cmd() && c2.record_read_key(&s2, b"c") == RecordOutcome::ScopeOverflow);
  track(&c1, &[b"ON", b"BCAST", b"NOLOOP", b"PREFIX", b"p:"])?;
  assert_eq!(
    track(&c1, &[b"ON", b"BCAST", b"PREFIX", b"a:", b"PREFIX", b"b:"]),
    Err(TrackingError::LimitExceeded)
  );
  let i = c1.tracking_info();
  assert!(i.enabled && i.bcast && i.noloop && i.prefixes == vec![b"p:".to_vec()]);
  let c2_id = c2.client_id().to_string();
  track(
    &c1,
    &[b"ON", b"OPTIN", b"NOLOOP", b"REDIRECT", c2_id.as_bytes()],
  )?;
  cache(&c1, b"YES")?;
  assert!(info_has(&c1, b"caching-yes")?);
  drop(c2);
  assert!(c1.tracking_info().broken_redirect && info_has(&c1, b"broken_redirect")?);
  track(&c1, &[b"ON", b"OPTOUT"])?;
  cache(&c1, b"NO")?;
  assert!(!c1.tracking_info().broken_redirect && info_has(&c1, b"caching-no")?);
  Ok(())
}

#[test]
fn parse_boundaries_self_redirect_and_register_with_id() -> TestResult {
  assert_eq!(
    parse_t(&[b"ON", b"PREFIX", b"p:", b"PREFIX", b"p:sub:"]),
    Err(TrackingError::PrefixRequiresBcast)
  );
  let Err(crlf) = parse_t(&[b"ON", b"BCAST", b"PREFIX", b"a\r\n", b"PREFIX", b"a\r\nb"]) else {
    return Err("expected PrefixOverlap error".into());
  };
  assert!(
    !crlf
      .to_wire_bytes()
      .iter()
      .any(|b| *b == b'\r' || *b == b'\n')
  );
  for bad in [b"+1".as_slice(), b"01", b"-0", b"9223372036854775808"] {
    assert_eq!(
      parse_t(&[b"ON", b"REDIRECT", bad]),
      Err(TrackingError::RedirectInt)
    );
  }
  let (hub, r, s, fa) = (
    TrackingHub::default(),
    res(1, 20),
    scope(1, 20, VALKEY_SPACE_IDENTITY, 0),
    full_access(),
  );
  for bad in [0, i64::MAX as u64 + 1] {
    assert_eq!(
      hub.register_with_id(bad, r, s, &fa).err(),
      Some(TrackingError::InvalidClientId)
    );
  }
  let a = hub.register_with_id(1, r, s, &fa)?;
  assert_eq!(
    hub.register_with_id(1, r, s, &fa).err(),
    Some(TrackingError::ClientIdConflict)
  );
  let b = hub.register(r, s, &fa)?;
  let aid = a.client_id().to_string();
  assert_eq!(b.client_id(), 2);
  track(&a, &[b"ON", b"REDIRECT", aid.as_bytes()])?;
  drop(a);
  drop(b);
  assert_eq!(hub.stats(), TrackingStats::default());
  Ok(())
}
