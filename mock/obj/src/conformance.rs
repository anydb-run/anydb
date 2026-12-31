//! Trait-only async conformance checks for `anydb_spi_obj` implementations.

use std::cell::Cell;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListPageReq, MAX_INFLIGHT_CHUNKS,
  MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec,
  StreamClass, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

fn parse_key(raw: &str) -> Result<ObjKey, Box<str>> {
  ObjKey::parse(raw).map_err(|e| format!("parse key {raw} failed: {e}").into_boxed_str())
}

/// Verifies [`ObjStore`] CRUD, range reads, `PutCond` preconditions, atomic CAS + epoch fencing,
/// compression metadata propagation, and paginated prefix listing.
pub async fn verify_obj_store<S: ObjStore>(store: &S) -> Result<(), Box<str>> {
  let k1 = parse_key("conf/obj/item1")?;
  let payload = b"0123456789abcdef";

  let meta = store
    .put(
      &k1,
      payload,
      PutCond::if_absent()
        .with_codec(CodecKind::Raw)
        .with_high_entropy_hint(true)
        .with_stream_class(StreamClass::ColdRepack),
    )
    .await
    .map_err(|e| format!("put IfAbsent failed: {e}").into_boxed_str())?;
  check(
    meta.size_byte == payload.len() as u64,
    "put size_byte mismatch",
  )?;
  check(meta.codec == CodecKind::Raw, "put codec metadata mismatch")?;
  check(
    meta.high_entropy_hint,
    "put high_entropy_hint metadata mismatch",
  )?;
  check(
    meta.stream_class == StreamClass::ColdRepack,
    "put stream_class metadata mismatch",
  )?;

  let dup = store.put(&k1, b"dup", PutCond::if_absent()).await;
  check(
    matches!(dup, Err(ObjErr::AlreadyExists)),
    "duplicate IfAbsent must return AlreadyExists",
  )?;

  let head = store
    .head(&k1)
    .await
    .map_err(|e| format!("head failed: {e}").into_boxed_str())?;
  check(head == meta, "head metadata mismatch")?;

  // Atomic IfVersion CAS checks.
  let bad_ver = store
    .put(&k1, b"cas-stale", PutCond::if_version(meta.version + 9))
    .await;
  check(
    matches!(bad_ver, Err(ObjErr::VersionConflict { .. })),
    "mismatched IfVersion must return VersionConflict",
  )?;
  let cas_ok = store
    .put(&k1, payload, PutCond::if_version(meta.version))
    .await
    .map_err(|e| format!("matching IfVersion failed: {e}").into_boxed_str())?;
  check(
    cas_ok.version > meta.version,
    "matching IfVersion must advance version",
  )?;
  check(
    cas_ok.etag != meta.etag,
    "matching IfVersion overwrite must produce distinct etag",
  )?;
  let cas_retry = store
    .put(&k1, b"cas-replay", PutCond::if_version(meta.version))
    .await;
  check(
    matches!(cas_retry, Err(ObjErr::VersionConflict { .. })),
    "stale IfVersion replay must return VersionConflict",
  )?;
  let absent_key = parse_key("conf/obj/missing-cas")?;
  let absent_cas = store.put(&absent_key, b"x", PutCond::if_version(42)).await;
  check(
    matches!(
      absent_cas,
      Err(ObjErr::VersionConflict {
        expected: 42,
        actual: 0,
      })
    ),
    "IfVersion on missing key must return VersionConflict with actual=0",
  )?;

  let got = store
    .get(&k1)
    .await
    .map_err(|e| format!("get failed: {e}").into_boxed_str())?;
  check(got.meta == cas_ok, "get metadata mismatch")?;
  check(got.data == payload, "get payload mismatch")?;
  check(
    got.meta.size_byte as usize == got.data.len(),
    "get metadata size_byte must match payload length",
  )?;

  let read_sess = store
    .open_read_session(&k1)
    .await
    .map_err(|e| format!("open_read_session failed: {e}").into_boxed_str())?;
  let slice = store
    .range_read_with_session(&read_sess, RangeSpec { off: 4, len: 6 })
    .await
    .map_err(|e| format!("range_read_with_session failed: {e}").into_boxed_str())?;
  check(slice == b"456789", "range_read payload mismatch")?;

  for range in [RangeSpec { off: 12, len: 8 }, RangeSpec { off: 0, len: 0 }] {
    check(
      matches!(
        store.range_read_with_session(&read_sess, range).await,
        Err(ObjErr::InvalidRange)
      ),
      "invalid session range must return InvalidRange",
    )?;
  }

  let oob = store.range_read(&k1, RangeSpec { off: 12, len: 8 }).await;
  check(
    matches!(oob, Err(ObjErr::InvalidRange)),
    "out-of-bounds range_read must return InvalidRange",
  )?;
  let zero_len = store.range_read(&k1, RangeSpec { off: 0, len: 0 }).await;
  check(
    matches!(zero_len, Err(ObjErr::InvalidRange)),
    "zero-length range_read must return InvalidRange",
  )?;

  let stale_del = store
    .delete(
      &k1,
      DeleteCond::if_version(cas_ok.version.saturating_add(9)),
    )
    .await
    .map_err(|e| format!("stale version delete failed: {e}").into_boxed_str())?;
  check(!stale_del, "mismatched version delete must return false")?;
  let preserved = store
    .head(&k1)
    .await
    .map_err(|e| format!("head after stale version delete failed: {e}").into_boxed_str())?;
  check(
    preserved == cas_ok,
    "mismatched version delete must preserve live object",
  )?;

  let removed = store
    .delete(&k1, DeleteCond::any())
    .await
    .map_err(|e| format!("delete failed: {e}").into_boxed_str())?;
  check(removed, "first delete must return true")?;
  let removed_again = store
    .delete(&k1, DeleteCond::any())
    .await
    .map_err(|e| format!("second delete failed: {e}").into_boxed_str())?;
  check(!removed_again, "second delete must return false")?;
  let missing_del_ver = store
    .delete(&k1, DeleteCond::if_version(cas_ok.version))
    .await
    .map_err(|e| format!("missing version delete failed: {e}").into_boxed_str())?;
  check(
    !missing_del_ver,
    "version delete on missing key must return false",
  )?;

  let k_ver_del = parse_key("conf/obj/del-ver")?;
  let ver_del_meta = store
    .put(&k_ver_del, b"cond-del-payload", PutCond::if_absent())
    .await
    .map_err(|e| format!("put for version delete failed: {e}").into_boxed_str())?;
  let cond_deleted = store
    .delete(&k_ver_del, DeleteCond::if_version(ver_del_meta.version))
    .await
    .map_err(|e| format!("matching version delete failed: {e}").into_boxed_str())?;
  check(cond_deleted, "matching version delete must return true")?;
  let replay_del_ver = store
    .delete(&k_ver_del, DeleteCond::if_version(ver_del_meta.version))
    .await
    .map_err(|e| format!("replay version delete failed: {e}").into_boxed_str())?;
  check(!replay_del_ver, "replay version delete must return false")?;
  let missing = store.get(&k1).await;
  check(
    matches!(missing, Err(ObjErr::NotFound)),
    "get after delete must return NotFound",
  )?;
  let missing_zero_range = store.range_read(&k1, RangeSpec { off: 0, len: 0 }).await;
  check(
    matches!(missing_zero_range, Err(ObjErr::NotFound)),
    "range_read(len=0) on missing key must return NotFound before InvalidRange",
  )?;

  // Epoch fencing.
  let zero_fence = store.fence_epoch("conf-zero-fence", Epoch(0)).await;
  check(
    matches!(
      zero_fence,
      Err(ObjErr::StaleEpoch {
        expected,
        actual: Epoch(0),
      }) if expected == Epoch(1)
    ),
    "fence_epoch(0) on unfenced scope must return StaleEpoch(expected=1, actual=0)",
  )?;
  let scope = "conf-fence-scope";
  let fenced = store
    .fence_epoch(scope, Epoch(3))
    .await
    .map_err(|e| format!("fence_epoch(3) failed: {e}").into_boxed_str())?;
  check(fenced == Epoch(3), "fence_epoch returned unexpected epoch")?;
  check(
    matches!(
      store.fence_epoch(scope, Epoch(3)).await,
      Err(ObjErr::StaleEpoch { .. })
    ),
    "equal fence_epoch must return StaleEpoch",
  )?;
  check(
    matches!(
      store.fence_epoch(scope, Epoch(2)).await,
      Err(ObjErr::StaleEpoch { .. })
    ),
    "lower fence_epoch must return StaleEpoch",
  )?;

  let fence_key = parse_key("conf/obj/fenced")?;
  let stale_put = store
    .put(&fence_key, b"stale", PutCond::fence(scope, Epoch(2)))
    .await;
  check(
    matches!(stale_put, Err(ObjErr::StaleEpoch { .. })),
    "stale fenced put must return StaleEpoch",
  )?;
  let fresh_meta = store
    .put(
      &fence_key,
      b"fresh",
      PutCond::fence(scope, Epoch(3)).with_match(PutMatch::IfAbsent),
    )
    .await
    .map_err(|e| format!("fresh fenced put failed: {e}").into_boxed_str())?;
  check(fresh_meta.epoch == Epoch(3), "fenced put epoch mismatch")?;
  let dup_fenced = store
    .put(
      &fence_key,
      b"dup",
      PutCond::fence(scope, Epoch(5)).with_match(PutMatch::IfAbsent),
    )
    .await;
  check(
    matches!(dup_fenced, Err(ObjErr::AlreadyExists)),
    "duplicate fenced IfAbsent must return AlreadyExists",
  )?;
  let stale_fenced_del = store
    .delete(&fence_key, DeleteCond::fence(scope, Epoch(2)))
    .await;
  check(
    matches!(stale_fenced_del, Err(ObjErr::StaleEpoch { .. })),
    "stale fenced delete must return StaleEpoch",
  )?;
  check(
    matches!(store.head(&fence_key).await, Ok(m) if m == fresh_meta),
    "rejected stale fenced delete must preserve live object",
  )?;
  // `delete` must never implicitly advance fence_epoch: Epoch(4) must still be accepted.
  let high_fenced_del = store
    .delete(
      &fence_key,
      DeleteCond::if_version(fresh_meta.version).with_fence(scope, Epoch(6)),
    )
    .await
    .map_err(|e| format!("fenced delete failed: {e}").into_boxed_str())?;
  check(high_fenced_del, "fenced delete must remove live object")?;
  let after_put_fence = store
    .fence_epoch(scope, Epoch(4))
    .await
    .map_err(|e| format!("fence_epoch(4) after Epoch(5) put failed: {e}").into_boxed_str())?;
  check(
    after_put_fence == Epoch(4),
    "put or delete implicitly bumped fence_epoch",
  )?;

  // Paginated prefix listing.
  let key_name_li = ["conf/page/01", "conf/page/02", "conf/page/03"];
  for name in key_name_li {
    let k = parse_key(name)?;
    store
      .put(&k, name.as_bytes(), PutCond::overwrite())
      .await
      .map_err(|e| format!("put page key {name} failed: {e}").into_boxed_str())?;
  }
  let other_key = parse_key("conf/other/01")?;
  store
    .put(&other_key, b"other", PutCond::overwrite())
    .await
    .map_err(|e| format!("put other key failed: {e}").into_boxed_str())?;

  let zero_page = store
    .list_page(&ListPageReq::prefix("conf/page/", 0))
    .await
    .map_err(|e| format!("list_page(0) failed: {e}").into_boxed_str())?;
  check(
    zero_page.item_li.is_empty() && !zero_page.truncated && zero_page.next_cursor.is_none(),
    "list_page(0) must return empty non-truncated page",
  )?;

  let mut cursor = None;
  let mut collected = Vec::new();
  loop {
    let page = store
      .list_page(&ListPageReq {
        prefix: Box::from("conf/page/"),
        start_after: cursor.clone(),
        limit: 2,
      })
      .await
      .map_err(|e| format!("list_page failed: {e}").into_boxed_str())?;
    check(page.item_li.len() <= 2, "list_page exceeded limit")?;
    for item in &page.item_li {
      collected.push(item.key.as_str().to_owned());
    }
    if !page.truncated {
      check(
        page.next_cursor.is_none(),
        "non-truncated page must not emit next_cursor",
      )?;
      break;
    }
    check(
      page.next_cursor.is_some(),
      "truncated page must emit next_cursor",
    )?;
    cursor = page.next_cursor;
  }
  check(
    collected.iter().map(String::as_str).eq(key_name_li),
    "paginated list_page order mismatch",
  )?;

  for name in key_name_li {
    if let Ok(k) = ObjKey::parse(name) {
      let _ = store.delete(&k, DeleteCond::any()).await;
    }
  }
  let _ = store.delete(&other_key, DeleteCond::any()).await;
  Ok(())
}

/// Verifies unary small-object `MAX_SMALL_OBJ_BYTE` rejection without persisting partial state.
pub async fn verify_small_obj_limit<S: ObjStore>(store: &S) -> Result<(), Box<str>> {
  let big_key = parse_key("conf/obj/oversized")?;
  let oversized = vec![0x5E_u8; MAX_SMALL_OBJ_BYTE + 1];
  let err = store.put(&big_key, &oversized, PutCond::overwrite()).await;
  check(
    matches!(
      err,
      Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual,
      }) if actual == MAX_SMALL_OBJ_BYTE + 1
    ),
    "unary put above MAX_SMALL_OBJ_BYTE must return PayloadTooLarge",
  )?;
  check(
    matches!(store.head(&big_key).await, Err(ObjErr::NotFound)),
    "rejected oversized unary put must leave no object",
  )?;
  Ok(())
}

/// Verifies [`ObjStreamStore`] parameter validation, oversized-chunk rejection, checksum
/// algorithm passthrough, cancellation atomicity, and ranged `get_stream` behavior.
pub async fn verify_obj_stream_store<S: ObjStore + ObjStreamStore>(
  store: &S,
) -> Result<(), Box<str>> {
  let invalid_key = parse_key("conf/stream/invalid")?;
  for bad_init in [
    StreamPutInit {
      key: invalid_key.clone(),
      cond: PutCond::overwrite(),
      chunk_byte: 0,
      max_inflight: 1,
      checksum_alg: ChecksumAlg::Crc32c,
    },
    StreamPutInit {
      key: invalid_key.clone(),
      cond: PutCond::overwrite(),
      chunk_byte: MAX_SMALL_OBJ_BYTE + 1,
      max_inflight: 1,
      checksum_alg: ChecksumAlg::Crc32c,
    },
    StreamPutInit {
      key: invalid_key.clone(),
      cond: PutCond::overwrite(),
      chunk_byte: 1024,
      max_inflight: 0,
      checksum_alg: ChecksumAlg::Crc32c,
    },
    StreamPutInit {
      key: invalid_key.clone(),
      cond: PutCond::overwrite(),
      chunk_byte: 1024,
      max_inflight: MAX_INFLIGHT_CHUNKS + 1,
      checksum_alg: ChecksumAlg::Crc32c,
    },
  ] {
    let res = store.put_stream(bad_init, || async { Ok(None) }).await;
    check(
      matches!(res, Err(ObjErr::InvalidArg(_))),
      "invalid StreamPutInit bounds must return InvalidArg",
    )?;
  }

  let over_chunk_key = parse_key("conf/stream/over-chunk")?;
  let mut sent_over = false;
  let over_res = store
    .put_stream(
      StreamPutInit {
        key: over_chunk_key.clone(),
        cond: PutCond::if_absent(),
        chunk_byte: 16,
        max_inflight: 2,
        checksum_alg: ChecksumAlg::Crc32c,
      },
      || {
        let out = if sent_over {
          None
        } else {
          sent_over = true;
          Some(vec![0xAA_u8; 17])
        };
        async move { Ok(out) }
      },
    )
    .await;
  check(
    matches!(over_res, Err(ObjErr::InvalidArg(_))),
    "stream chunk exceeding chunk_byte must return InvalidArg",
  )?;
  check(
    matches!(store.head(&over_chunk_key).await, Err(ObjErr::NotFound)),
    "oversized stream chunk must leave no committed object",
  )?;

  let cancel_key = parse_key("conf/stream/cancelled")?;
  let step = Cell::new(0_u8);
  let cancel_res = store
    .put_stream(
      StreamPutInit::new(cancel_key.clone(), PutCond::if_absent()),
      || {
        let s = step.get();
        step.set(s + 1);
        async move {
          match s {
            0 => Ok(Some(vec![1_u8; 64])),
            1 => Err(ObjErr::Cancelled),
            _ => Ok(None),
          }
        }
      },
    )
    .await;
  check(
    matches!(cancel_res, Err(ObjErr::Cancelled)),
    "cancelled put_stream must return Cancelled",
  )?;
  check(
    matches!(store.head(&cancel_key).await, Err(ObjErr::NotFound)),
    "cancelled put_stream must leave zero committed object",
  )?;

  for (suffix, alg) in [
    ("crc32", ChecksumAlg::Crc32),
    ("crc32c", ChecksumAlg::Crc32c),
  ] {
    let key = parse_key(&format!("conf/stream/{suffix}"))?;
    let part_li = [b"01234567".to_vec(), b"89abcdef".to_vec(), b"ghij".to_vec()];
    let idx = Cell::new(0_usize);
    let expected = Checksum::compute(alg, b"0123456789abcdefghij");
    let meta = store
      .put_stream(
        StreamPutInit {
          key: key.clone(),
          cond: PutCond::if_absent(),
          chunk_byte: 8,
          max_inflight: 2,
          checksum_alg: alg,
        },
        || {
          let cur = idx.get();
          let next = part_li.get(cur).cloned();
          idx.set(cur + 1);
          async move { Ok(next) }
        },
      )
      .await
      .map_err(|e| format!("put_stream({suffix}) failed: {e}").into_boxed_str())?;
    check(
      meta.checksum == expected,
      &format!("put_stream({suffix}) checksum mismatch: {}", meta.checksum),
    )?;
    check(meta.size_byte == 20, "put_stream size_byte mismatch")?;

    let got = store
      .get(&key)
      .await
      .map_err(|e| format!("get after put_stream({suffix}) failed: {e}").into_boxed_str())?;
    check(
      got.meta.checksum == expected,
      "persisted checksum_alg mismatch",
    )?;
    check(got.data == b"0123456789abcdefghij", "get payload mismatch")?;

    let mut streamed = Vec::new();
    let total = store
      .get_stream(
        StreamGetReq {
          key: key.clone(),
          range: Some(RangeSpec { off: 6, len: 9 }),
          chunk_byte: 4,
          max_inflight: 2,
        },
        |chunk| {
          let too_big = chunk.len() > 4;
          if !too_big {
            streamed.extend_from_slice(&chunk);
          }
          async move {
            if too_big {
              Err(ObjErr::Protocol("chunk exceeded chunk_byte".into()))
            } else {
              Ok(())
            }
          }
        },
      )
      .await
      .map_err(|e| format!("get_stream({suffix}) failed: {e}").into_boxed_str())?;
    check(total == 9, "ranged get_stream byte count mismatch")?;
    check(
      streamed == b"6789abcde",
      "ranged get_stream payload mismatch",
    )?;

    // Concurrent overwrite during get_stream must still deliver the entry snapshot cleanly.
    let mut snapshot_out = Vec::new();
    let mut chunk_idx = 0_usize;
    let snap_key = key.clone();
    let snap_total = store
      .get_stream(
        StreamGetReq {
          key: key.clone(),
          range: None,
          chunk_byte: 5,
          max_inflight: 2,
        },
        |chunk| {
          snapshot_out.extend_from_slice(&chunk);
          let should_overwrite = chunk_idx == 0;
          chunk_idx += 1;
          let k = snap_key.clone();
          async move {
            if should_overwrite {
              let _ = store.put(&k, b"OVERWRITTEN!", PutCond::default()).await?;
            }
            Ok(())
          }
        },
      )
      .await
      .map_err(|e| format!("snapshot get_stream({suffix}) failed: {e}").into_boxed_str())?;
    check(
      snap_total == 20 && snapshot_out == b"0123456789abcdefghij",
      "get_stream did not preserve entry snapshot across concurrent overwrite",
    )?;
    let latest = store
      .get(&key)
      .await
      .map_err(|e| format!("get after overwrite({suffix}) failed: {e}").into_boxed_str())?;
    check(
      latest.data == b"OVERWRITTEN!",
      "concurrent overwrite did not publish new version",
    )?;

    let _ = store.delete(&key, DeleteCond::any()).await;
  }

  for bad_get in [
    StreamGetReq {
      key: invalid_key.clone(),
      range: None,
      chunk_byte: 0,
      max_inflight: 2,
    },
    StreamGetReq {
      key: invalid_key.clone(),
      range: None,
      chunk_byte: 1024,
      max_inflight: 0,
    },
  ] {
    let res = store.get_stream(bad_get, |_| async { Ok(()) }).await;
    check(
      matches!(res, Err(ObjErr::InvalidArg(_))),
      "invalid StreamGetReq bounds must return InvalidArg",
    )?;
  }

  let missing_stream_range = store
    .get_stream(
      StreamGetReq {
        key: invalid_key,
        range: Some(RangeSpec { off: 0, len: 0 }),
        chunk_byte: 1024,
        max_inflight: 2,
      },
      |_| async { Ok(()) },
    )
    .await;
  check(
    matches!(missing_stream_range, Err(ObjErr::NotFound)),
    "get_stream(len=0) on missing key must return NotFound before InvalidRange",
  )?;

  Ok(())
}
