//! Trait-only async conformance checks for `anydb_spi_obj` implementations.

use anydb_spi_obj::{
  CodecKind, ListPageReq, ObjAlignedStore, ObjErr, ObjKey, ObjStore, PutCond, PutMatch, RangeSpec,
  StreamClass,
};
use anydb_spi_type::Epoch;

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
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
  check(meta.size_byte == payload.len() as u64, "put size_byte mismatch")?;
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
  let cas_retry = store
    .put(&k1, b"cas-replay", PutCond::if_version(meta.version))
    .await;
  check(
    matches!(cas_retry, Err(ObjErr::VersionConflict { .. })),
    "stale IfVersion replay must return VersionConflict",
  )?;
  let absent_key = parse_key("conf/obj/missing-cas")?;
  let absent_cas = store
    .put(&absent_key, b"x", PutCond::if_version(42))
    .await;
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
  check(got == payload, "get payload mismatch")?;

  let slice = store
    .range_read(&k1, RangeSpec { off: 4, len: 6 })
    .await
    .map_err(|e| format!("range_read failed: {e}").into_boxed_str())?;
  check(slice == b"456789", "range_read payload mismatch")?;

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

  let removed = store
    .delete(&k1)
    .await
    .map_err(|e| format!("delete failed: {e}").into_boxed_str())?;
  check(removed, "first delete must return true")?;
  let removed_again = store
    .delete(&k1)
    .await
    .map_err(|e| format!("second delete failed: {e}").into_boxed_str())?;
  check(!removed_again, "second delete must return false")?;
  let missing = store.get(&k1).await;
  check(
    matches!(missing, Err(ObjErr::NotFound)),
    "get after delete must return NotFound",
  )?;

  // Epoch fencing.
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
  // `put` must never implicitly advance fence_epoch: Epoch(4) must still be accepted by `fence_epoch`.
  let after_put_fence = store
    .fence_epoch(scope, Epoch(4))
    .await
    .map_err(|e| format!("fence_epoch(4) after Epoch(5) put failed: {e}").into_boxed_str())?;
  check(
    after_put_fence == Epoch(4),
    "put implicitly bumped fence_epoch",
  )?;
  let _ = store.delete(&fence_key).await;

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
      let _ = store.delete(&k).await;
    }
  }
  let _ = store.delete(&other_key).await;
  Ok(())
}

/// Verifies [`ObjAlignedStore`] buffer-lending write and ranged read roundtrips.
pub async fn verify_obj_aligned_store<S: ObjAlignedStore>(store: &S) -> Result<(), Box<str>> {
  let key = parse_key("conf/aligned/item1")?;
  let src = b"aligned-buffer-payload".to_vec();
  let (put_res, returned_src) = store.put_buf(&key, src, PutCond::overwrite()).await;
  let meta = put_res.map_err(|e| format!("put_buf failed: {e}").into_boxed_str())?;
  check(
    meta.size_byte == returned_src.len() as u64,
    "put_buf size_byte mismatch",
  )?;

  let dst = vec![0_u8; 6];
  let (read_res, filled) = store
    .range_read_into(&key, RangeSpec { off: 8, len: 6 }, dst)
    .await;
  let read_len = read_res.map_err(|e| format!("range_read_into failed: {e}").into_boxed_str())?;
  check(read_len == 6, "range_read_into byte count mismatch")?;
  check(
    filled.get(..read_len) == Some(b"buffer".as_slice()),
    "range_read_into payload mismatch",
  )?;

  let bad_buf = vec![0_u8; 4];
  let (bad_res, _) = store
    .range_read_into(&key, RangeSpec { off: 100, len: 4 }, bad_buf)
    .await;
  check(
    matches!(bad_res, Err(ObjErr::InvalidRange)),
    "out-of-bounds range_read_into must return InvalidRange",
  )?;

  let _ = store.delete(&key).await;
  Ok(())
}
