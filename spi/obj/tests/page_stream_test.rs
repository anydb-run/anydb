use anydb_spi_obj::{
  CodecKind, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, PutCond, StreamClass,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

#[test]
fn stream_init_and_get_req_validate_bounds() {
  let key = ObjKey::parse("stream/item.bin").unwrap();
  let put_init = StreamPutInit::new(key.clone(), PutCond::overwrite());
  let () = put_init
    .validate()
    .expect("default StreamPutInit must validate");

  let get_req = StreamGetReq::new(key);
  let () = get_req
    .validate()
    .expect("default StreamGetReq must validate");

  for bad_chunk in [0, MAX_SMALL_OBJ_BYTE + 1] {
    let mut bad_put = put_init.clone();
    bad_put.chunk_byte = bad_chunk;
    assert!(matches!(bad_put.validate(), Err(ObjErr::InvalidArg(_))));

    let mut bad_get = get_req.clone();
    bad_get.chunk_byte = bad_chunk;
    assert!(matches!(bad_get.validate(), Err(ObjErr::InvalidArg(_))));
  }

  for bad_inflight in [0, MAX_INFLIGHT_CHUNKS + 1] {
    let mut bad_put = put_init.clone();
    bad_put.max_inflight = bad_inflight;
    assert!(matches!(bad_put.validate(), Err(ObjErr::InvalidArg(_))));

    let mut bad_get = get_req.clone();
    bad_get.max_inflight = bad_inflight;
    assert!(matches!(bad_get.validate(), Err(ObjErr::InvalidArg(_))));
  }
}

#[test]
fn put_cond_default_codecs_and_explicit_raw_override() {
  assert_eq!(PutCond::default().codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::overwrite().codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::if_absent().codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::if_version(1).codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::fence("s", Epoch(1)).codec, CodecKind::Lz4Fast);

  assert_eq!(
    PutCond::overwrite()
      .with_stream_class(StreamClass::Fresh)
      .codec,
    CodecKind::Lz4Fast
  );
  assert_eq!(
    PutCond::overwrite()
      .with_stream_class(StreamClass::Journal)
      .codec,
    CodecKind::Lz4Fast
  );
  assert_eq!(
    PutCond::overwrite()
      .with_stream_class(StreamClass::GcRewrite)
      .codec,
    CodecKind::Lz4Fast
  );

  let cold = PutCond::overwrite().with_stream_class(StreamClass::ColdRepack);
  assert_eq!(cold.codec, CodecKind::MzstdFrame);
  assert_eq!(cold.stream_class, StreamClass::ColdRepack);

  let raw_cold_before = PutCond::if_absent()
    .with_codec(CodecKind::Raw)
    .with_stream_class(StreamClass::ColdRepack);
  assert_eq!(raw_cold_before.codec, CodecKind::Raw);
  assert_eq!(raw_cold_before.stream_class, StreamClass::ColdRepack);

  let raw_cold_after = PutCond::if_absent()
    .with_stream_class(StreamClass::ColdRepack)
    .with_codec(CodecKind::Raw);
  assert_eq!(raw_cold_after.codec, CodecKind::Raw);
  assert_eq!(raw_cold_after.stream_class, StreamClass::ColdRepack);
}
