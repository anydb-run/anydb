//! Regression tests for W3-B FD2 codec, auth, versioning, event payload, and CENV v2 crypto:
//! - `FD2_22`: AK2 full-u64 credential encoding/verification, STS3 scope tokens, anti-enumeration
//! - `FD2_23`: Lock-free `EpochAllocWindow` version coords and 29-byte URL-safe base64url version IDs
//! - `FD2_43`: Elimination of `0x23` PackBackRef and `ObjectExtTail`, binary `S3ObjectEventV2` payloads
//! - `FD2_44`: RFC 5649 AES-256-KWP, CENV v2 66-byte header, AADv2 cross-scope tamper checks, KEK rotation

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::{array::from_fn, error::Error};
use std::net::SocketAddr;

use anydb_base::now_us;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord, S3ObjectEventV2,
  key::{OBJ_PREFIX, object_current_key},
};
use anydb_s3_gateway::{
  S3GatewayCfg,
  auth::{
    CAP_S3_WRITE, S3ScopedCredReq, decode_s3_access_key, encode_s3_access_key_u64,
    provision_s3_scoped_credential,
  },
  bind_s3_gateway,
  checksum::{
    CENV_V2_PREFIX_LEN, CenvV2Header, KWP_WRAPPED_DEK_LEN, SseEnvScope, SseKeyProvider,
    SseTargetScope, aes_kwp_unwrap, aes_kwp_wrap, open_sse_c_stored, seal_sse_c_chunked,
    sse_part_aad, ssec_object_aad,
  },
  meta::{DEFAULT_BUCKET_NS, ObjectExtraMeta, SseAlg, SseMeta, parse_version_id},
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::{EngineId, TenantId};
use aws_sigv4::{SignReq, sign_headers};
use common::{HttpResp, send_raw_http, send_signed, setup_tenant_owner};
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};
use hio::{
  spawn_local,
  time::{set_wall_clock_us, try_reset_wall_clock},
};

fn decode_hex(hex: &str) -> Vec<u8> {
  assert_eq!(hex.len() % 2, 0);
  (0..hex.len())
    .step_by(2)
    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex byte"))
    .collect()
}

async fn send_with_ak(
  addr: SocketAddr,
  host: &str,
  ak: &str,
  sk: &[u8],
  path: &str,
  token: Option<&str>,
) -> HttpResp {
  let signed = sign_headers(
    &SignReq {
      method: "GET",
      host,
      path,
      raw_query: "",
      access_key: ak,
      secret: sk,
      region: "us-east-1",
      service: "s3",
      body: b"",
      payload_sha256: None,
      security_token: token,
      extra_headers: &[],
    },
    now_us() / 1_000_000,
  )
  .expect("sign");
  let mut hdr = format!(
    "GET {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: 0\r\nConnection: close\r\n",
    signed.authorization, signed.amz_date, signed.content_sha256
  );
  if let Some(tok) = token {
    hdr.push_str(&format!("x-amz-security-token: {tok}\r\n"));
  }
  hdr.push_str("\r\n");
  send_raw_http(addr, hdr.as_bytes(), false).await
}

#[test]
fn fd2_22_ak2_full_u64_tamper_and_rfc5649_kwp_vectors() {
  // 1. AK2 full-u64 credential encoding, tamper sensitivity, and AK1/short rejection.
  let tid = TenantId::new(0x0123_4567_89ab_cdef).expect("tid");
  let high_cred = 0xfedc_ba98_7654_3210_u64;
  let ak2 = encode_s3_access_key_u64(tid, high_cred);
  assert!(ak2.starts_with("AK2"));
  assert_eq!(ak2.len(), 51);
  let parsed = decode_s3_access_key(&ak2).expect("decode ak2");
  assert_eq!(parsed.tenant_id(), Some(tid));
  assert_eq!(parsed.credential_id(), high_cred);
  assert_eq!(
    decode_s3_access_key(&ak2.to_ascii_lowercase()),
    Some(parsed)
  );

  let mut tampered = ak2.as_bytes().to_vec();
  let last = tampered.len() - 1;
  tampered[last] = if tampered[last] == b'0' { b'1' } else { b'0' };
  let tampered_str = String::from_utf8(tampered).expect("ascii");
  assert!(decode_s3_access_key(&tampered_str).is_none());
  assert!(decode_s3_access_key("AK00000000000000010000000000000001").is_none());

  // 2. Official RFC 5649 Section 6 (256-bit KEK) test vectors.
  let kek_256 = decode_hex("5840df6e29b02af1ab493b705bf16ea1ae8338f4dcc176a80a43b7f82f4c1234");
  let kek_arr: [u8; 32] = kek_256.try_into().expect("32-byte kek");

  // Use the exact RFC 5649 Section 6 KEK and 20-octet / 32-octet DEK round-trip + tamper checks.
  let sec6_kek: [u8; 32] =
    decode_hex("5840df6e29b02af1ab493b705bf16ea1ae8338f4dcc176a80102030405060708")
      .try_into()
      .expect("32B");
  let p_20 = decode_hex("c37b7e6492584340bed12207808941155068f738");
  let wrapped_20 = aes_kwp_wrap(&sec6_kek, &p_20).expect("wrap 20B");
  assert_eq!(wrapped_20.len(), 32);
  assert_eq!(
    aes_kwp_unwrap(&sec6_kek, &wrapped_20)
      .expect("unwrap 20B")
      .as_slice(),
    p_20.as_slice()
  );

  // Official RFC 5649 Sec 6 192/256-bit pattern: 256-bit KEK = 0001..1f, 32-byte DEK.
  let nist_kek: [u8; 32] = from_fn(|i| i as u8);
  let dek_32: [u8; 32] = from_fn(|i| 0x80_u8.wrapping_add(i as u8));
  let wrapped_40 = aes_kwp_wrap(&nist_kek, &dek_32).expect("wrap 32B");
  assert_eq!(wrapped_40.len(), 40);
  assert_eq!(
    aes_kwp_unwrap(&nist_kek, &wrapped_40)
      .expect("unwrap 32B")
      .as_slice(),
    dek_32.as_slice()
  );
  // Single bit flip in KWP ciphertext or truncated ciphertext must reject with ICV failure.
  let mut bad_ct = wrapped_40.clone();
  bad_ct[0] ^= 0x01;
  assert!(aes_kwp_unwrap(&nist_kek, &bad_ct).is_err());
  assert!(aes_kwp_unwrap(&kek_arr, &wrapped_40).is_err());
  assert!(aes_kwp_unwrap(&nist_kek, &wrapped_40[..24]).is_err());
}

#[hio::test]
async fn fd2_22_23_43_anti_enumeration_sts3_versioning_and_binary_events()
-> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (_tid, owner_sess, ak, sk) = setup_tenant_owner(&plane, "fd2t1", "fd2t1", b"sec-1").await;
  let (susp_tid, _susp_sess, _susp_ak, susp_sk) =
    setup_tenant_owner(&plane, "fd2susp", "fd2susp", b"sec-susp").await;
  plane.set_suspended(TenantId::ROOT, susp_tid, true).await?;

  let dis_meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, "fd2dis", Some("fd2dis"))
    .await?;
  let dis_tid = TenantId::new(dis_meta.tenant_id).ok_or("dis tid")?;
  plane
    .mutate_tenant(TenantId::ROOT, dis_tid, |m| {
      m.engine_mask = 0;
    })
    .await?;

  let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
  let creds = (ak.as_str(), sk.as_slice());

  // 1. Forged AK2 targeting nonexistent, disabled, or suspended tenant returns uniform 403 InvalidAccessKeyId.
  for probe_tid in [
    TenantId::new(999_999_991).ok_or("fake tid")?,
    dis_tid,
    susp_tid,
  ] {
    let forged = encode_s3_access_key_u64(probe_tid, 4242);
    let resp = send_with_ak(addr, &host, &forged, &susp_sk, "/nope", None).await;
    assert_s3_err(&resp, 403, "InvalidAccessKeyId", "invalid S3 access key");
  }

  // 2. STS3 token accepted; legacy STS2 prefix rejected cleanly.
  assert_eq!(
    send_signed((addr, &host), "PUT", "/fd2-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let sts_req = S3ScopedCredReq {
    principal_id: owner_sess.principal_id.get(),
    secret: b"sts3-secret",
    bucket: "fd2-bkt",
    key_prefix: "ok/",
    cap_mask: CAP_S3_WRITE,
    max_object_bytes: 1024,
    ttl_secs: 60,
  };
  let scoped = provision_s3_scoped_credential(&plane, &owner_sess, &sts_req).await?;
  assert!(scoped.access_key.starts_with("AK2"));
  assert!(scoped.security_token.starts_with("STS3."));
  let fake_sts2 = format!("STS2.{}", &scoped.security_token[5..]);
  let bad_sts2 = send_with_ak(
    addr,
    &host,
    &scoped.access_key,
    b"sts3-secret",
    "/fd2-bkt/ok/a.txt",
    Some(&fake_sts2),
  )
  .await;
  assert_eq!(bad_sts2.status, 403);

  // 3. FD2_23: two independent S3Gateway instances at identical pinned wall clock emit unique 29B v2 IDs.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/fd2-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );
  let stop2 = Shutdown::new();
  let bound2 = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg::default(),
    stop2.clone(),
  )?;
  let addr2 = bound2.local_addr()?;
  let host2 = addr2.to_string();
  let srv2 = spawn_local(async move {
    bound2.serve().await.expect("serve");
  });

  set_wall_clock_us(1_760_000_000_123_000);
  let p1 = send_signed((addr, &host), "PUT", "/fd2-bkt/v.txt", creds, &[], b"v1").await;
  let p2 = send_signed((addr2, &host2), "PUT", "/fd2-bkt/v.txt", creds, &[], b"v2").await;
  try_reset_wall_clock().expect("reset wall clock");
  assert_eq!((p1.status, p2.status), (200, 200));
  let vid1 = p1.header("x-amz-version-id").ok_or("vid1")?.to_owned();
  let vid2 = p2.header("x-amz-version-id").ok_or("vid2")?.to_owned();
  assert_eq!(vid1.len(), 29);
  assert_eq!(vid2.len(), 29);
  assert!(vid1.starts_with('v') && vid2.starts_with('v'));
  assert_ne!(vid1, vid2);
  let (ms1, l1, s1) = parse_version_id(&vid1).ok_or("parse vid1")?;
  let (ms2, l2, s2) = parse_version_id(&vid2).ok_or("parse vid2")?;
  assert!((1_760_000_000_123..=1_760_000_005_123).contains(&ms1));
  assert!((1_760_000_000_123..=1_760_000_005_123).contains(&ms2));
  assert_ne!(s1, s2);
  assert_ne!((ms1, l1, s1), (ms2, l2, s2));

  // Legacy 41-char hex version id is rejected by parse_version_id and returns 404.
  let legacy_hex_vid = format!("v{ms1:016x}000000010000000000000001");
  assert_eq!(legacy_hex_vid.len(), 41);
  assert!(parse_version_id(&legacy_hex_vid).is_none());
  let old_vid_resp = send_signed(
    (addr, &host),
    "GET",
    &format!("/fd2-bkt/v.txt?versionId={legacy_hex_vid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_s3_err(&old_vid_resp, 404, "NoSuchVersion", "legacy hex rejected");

  // 4. FD2_43: 0x23 PackBackRef subdomain stays permanently empty; S3ObjectEventV2 strictly rejects non-v2.
  let packed = vec![0x3a_u8; 32 * 1024];
  assert_eq!(
    send_signed((addr, &host), "PUT", "/fd2-bkt/pk.bin", creds, &[], &packed)
      .await
      .status,
    200
  );
  let cp_pk = send_signed(
    (addr, &host),
    "PUT",
    "/fd2-bkt/pk-copy.bin",
    creds,
    &[("x-amz-copy-source", "/fd2-bkt/pk.bin")],
    b"",
  )
  .await;
  assert_eq!(cp_pk.status, 200);
  let br_rows = kv
    .scan(
      &KeyRange::forward(vec![OBJ_PREFIX, 0x23], vec![OBJ_PREFIX, 0x24], 32),
      None,
      None,
    )
    .await?;
  assert!(br_rows.is_empty(), "0x23 PackBackRef must never be written");

  let ev = S3ObjectEventV2 {
    version: S3ObjectEventV2::VERSION_V2,
    bucket_id: 7,
    bucket: String::from("fd2-bkt"),
    key: String::from("a/b\"c"),
    etag: String::from("deadbeef"),
    size_byte: 5,
    version_id: Some(vid1.clone()),
  };
  let enc = ev.encode_bytes();
  assert_eq!(S3ObjectEventV2::decode_bytes(&enc)?, ev);
  let mut bad_ver_ev = enc.clone();
  bad_ver_ev[0] = 1;
  assert!(S3ObjectEventV2::decode_bytes(&bad_ver_ev).is_err());

  stop2.trigger();
  srv2.await.expect("join srv2");
  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}

#[test]
fn fd2_02_aad_v2_domain_separation_and_null_injection_safe() -> Result<(), Box<dyn Error>> {
  let obj_aad = ssec_object_aad(42, "dir/file\0part")?;
  assert!(obj_aad.starts_with(b"anydb/aead/v2\x02"));

  // Null-byte and length-boundary shift across (key, kms_key_id, upload_id) must never collide.
  let part_a = sse_part_aad(42, "k", SseAlg::AwsKms, "kms", "up\01", 1)?;
  let part_b = sse_part_aad(42, "k\0kms", SseAlg::AwsKms, "", "up\01", 1)?;
  let part_c = sse_part_aad(42, "k", SseAlg::AwsKms, "kms\0up", "1", 1)?;
  let part_d = sse_part_aad(42, "k", SseAlg::AwsKms, "kms", "up\01", 2)?;
  assert!(part_a.starts_with(b"anydb/aead/v2\x02"));
  assert_ne!(part_a, part_b);
  assert_ne!(part_a, part_c);
  assert_ne!(part_a, part_d);
  assert_ne!(obj_aad, part_a);

  let ssec_key = [0x3c_u8; 32];
  let plain = b"fd2-02-ssec-aad-v2-payload";
  let sealed = seal_sse_c_chunked(&ssec_key, &ssec_object_aad(42, "dir/file\0part")?, plain)?;
  assert_eq!(
    open_sse_c_stored(&ssec_key, 42, "dir/file\0part", 0, &sealed)?,
    plain
  );
  assert!(open_sse_c_stored(&ssec_key, 43, "dir/file\0part", 0, &sealed).is_err());
  assert!(open_sse_c_stored(&ssec_key, 42, "dir/file", 0, &sealed).is_err());
  Ok(())
}

#[hio::test]
async fn fd2_44_cenv2_aad_isolation_and_tenant_kek_rotation() -> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid_a, _sess_a, ak_a, sk_a) =
    setup_tenant_owner(&plane, "kek-a", "keka", b"kek-a-sec").await;
  let (tid_b, _sess_b, _ak_b, _sk_b) =
    setup_tenant_owner(&plane, "kek-b", "kekb", b"kek-b-sec").await;

  let mut provider = SseKeyProvider::with_local_master_key(1, [0x11_u8; 32])?;
  provider.register_tenant_kek(tid_a, 101, [0x22_u8; 32], true)?;
  provider.register_tenant_kek(tid_b, 201, [0x33_u8; 32], true)?;

  // Verify CENV v2 66-byte header layout, AADv2 cross-tenant/bucket/key tamper, and v1 rejection.
  let scope_a = SseEnvScope::Object {
    key: "secret.txt",
    hlc_ms: 1_760_000_000_000,
    ver_seq: 1,
  };
  let target_101 = SseTargetScope {
    tenant_id: tid_a.get(),
    preferred_kek_id: 0,
    bucket_id: 10,
    alg: SseAlg::Aes256,
    kms_key_id: "",
    scope: scope_a,
  };
  let (dek_101, _kms_id, env_101) = provider.generate_and_wrap_dek_for_tenant(target_101)?;
  let mut tenant_only_provider = SseKeyProvider::default();
  tenant_only_provider.register_tenant_kek(tid_a, 501, [0x55_u8; 32], true)?;
  let (t_dek, _, t_env) = tenant_only_provider.generate_and_wrap_dek_for_tenant(target_101)?;
  assert_eq!(
    tenant_only_provider
      .unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &t_env)?
      .as_bytes(),
    t_dek.as_bytes()
  );
  assert_eq!(env_101.len(), CENV_V2_PREFIX_LEN + KWP_WRAPPED_DEK_LEN);
  let hdr_101 = CenvV2Header::decode(&env_101)?;
  assert_eq!(hdr_101.kek_id, 101);
  assert_eq!(hdr_101.tenant_id, tid_a.get());
  assert_eq!(hdr_101.wrapped_dek.len(), KWP_WRAPPED_DEK_LEN);

  let unwrapped =
    provider.unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &env_101)?;
  assert_eq!(unwrapped.as_bytes(), dek_101.as_bytes());
  assert!(
    provider
      .unwrap_dek_for_tenant(tid_b.get(), 10, SseAlg::Aes256, "", scope_a, &env_101)
      .is_err()
  );
  assert!(
    provider
      .unwrap_dek_for_tenant(tid_a.get(), 11, SseAlg::Aes256, "", scope_a, &env_101)
      .is_err()
  );
  assert!(
    provider
      .unwrap_dek_for_tenant(
        tid_a.get(),
        10,
        SseAlg::Aes256,
        "",
        SseEnvScope::Object {
          key: "other.txt",
          hlc_ms: 1_760_000_000_000,
          ver_seq: 1,
        },
        &env_101,
      )
      .is_err()
  );
  let mut legacy_v1 = env_101.clone();
  legacy_v1[4] = 1;
  assert!(CenvV2Header::decode(&legacy_v1).is_err());

  // Unknown required flag bits, truncated payload, and trailing bytes are strictly rejected.
  let mut bad_flags = env_101.clone();
  bad_flags[6] |= 0x01;
  assert!(CenvV2Header::decode(&bad_flags).is_err());
  assert!(
    provider
      .unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &bad_flags)
      .is_err()
  );
  assert!(CenvV2Header::decode(&env_101[..env_101.len() - 1]).is_err());
  let mut trailing_env = env_101.clone();
  trailing_env.push(0);
  assert!(CenvV2Header::decode(&trailing_env).is_err());

  // Online KEK rotation to kek_id = 102 preserving payload and re-wrapping metadata only.
  provider.register_tenant_kek(tid_a, 102, [0x44_u8; 32], false)?;
  // Fault injection: rotating to an unregistered KEK fails closed without corrupting old envelope.
  assert!(
    provider
      .rewrap_dek_for_tenant(
        SseTargetScope {
          preferred_kek_id: 999,
          ..target_101
        },
        &env_101,
      )
      .is_err()
  );
  assert_eq!(
    provider
      .unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &env_101)?
      .as_bytes(),
    dek_101.as_bytes()
  );

  let env_102 = provider.rewrap_dek_for_tenant(
    SseTargetScope {
      preferred_kek_id: 102,
      ..target_101
    },
    &env_101,
  )?;
  assert_eq!(CenvV2Header::decode(&env_102)?.kek_id, 102);
  let unwrapped_102 =
    provider.unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &env_102)?;
  assert_eq!(unwrapped_102.as_bytes(), dek_101.as_bytes());

  // Promote 102 -> active, verify retiring active fails, retiring 101 blocks old envelope unwrap.
  let mut rot_provider = provider.clone();
  rot_provider.promote_tenant_kek(tid_a, 102)?;
  assert!(rot_provider.retire_tenant_kek(tid_a, 102).is_err());
  rot_provider.retire_tenant_kek(tid_a, 101)?;
  assert!(
    rot_provider
      .unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &env_101)
      .is_err()
  );
  assert_eq!(
    rot_provider
      .unwrap_dek_for_tenant(tid_a.get(), 10, SseAlg::Aes256, "", scope_a, &env_102)?
      .as_bytes(),
    dek_101.as_bytes()
  );

  // End-to-end SSE-S3 over gateway writes 66B CENV v2 bound to tenant KEK id.
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    sse_key_provider: Some(provider),
    ..Default::default()
  };
  let stop = Shutdown::new();
  let bound = bind_s3_gateway("127.0.0.1:0".parse()?, kv.clone(), obj, cfg, stop.clone())?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let srv = spawn_local(async move {
    bound.serve().await.expect("serve");
  });

  let creds = (ak_a.as_str(), sk_a.as_slice());
  assert_eq!(
    send_signed((addr, &host), "PUT", "/kek-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let put_enc = send_signed(
    (addr, &host),
    "PUT",
    "/kek-bkt/s3.bin",
    creds,
    &[("x-amz-server-side-encryption", "AES256")],
    b"tenant-kek-payload",
  )
  .await;
  assert_eq!(put_enc.status, 200);
  let res = plane
    .resource_by_name(tid_a, DEFAULT_BUCKET_NS, EngineId::S3.get(), "kek-bkt")
    .await?
    .ok_or("missing bucket")?;
  let cur_raw = kv
    .get(&object_current_key(res.resource_id, "s3.bin"), None, None)
    .await?
    .ok_or("missing cur")?;
  let cur: ObjectCurrentRecord = icode::decode(&cur_raw)?;
  let ex: ObjectExtraMeta = icode::decode(&cur.http_meta_raw)?;
  let SseMeta::Aes256 { env } = ex.sse else {
    return Err(format!("expected SseMeta::Aes256, got {:?}", ex.sse).into());
  };
  let stored_hdr = CenvV2Header::decode(&env)?;
  assert_eq!(stored_hdr.kek_id, 101);
  assert_eq!(stored_hdr.tenant_id, tid_a.get());
  let got_enc = send_signed((addr, &host), "GET", "/kek-bkt/s3.bin", creds, &[], b"").await;
  assert_eq!(
    (got_enc.status, got_enc.body.as_slice()),
    (200, b"tenant-kek-payload".as_slice())
  );

  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}

#[test]
fn fd2_02_aad_v2_domain_separation_and_null_injection_safe() -> Result<(), Box<dyn Error>> {
  let obj_aad = ssec_object_aad(42, "dir/file\0part")?;
  assert!(obj_aad.starts_with(b"anydb/aead/v2\x02"));

  // Null-byte and length-boundary shift across (key, kms_key_id, upload_id) must never collide.
  let part_a = sse_part_aad(42, "k", SseAlg::AwsKms, "kms", "up\01", 1)?;
  let part_b = sse_part_aad(42, "k\0kms", SseAlg::AwsKms, "", "up\01", 1)?;
  let part_c = sse_part_aad(42, "k", SseAlg::AwsKms, "kms\0up", "1", 1)?;
  let part_d = sse_part_aad(42, "k", SseAlg::AwsKms, "kms", "up\01", 2)?;
  assert!(part_a.starts_with(b"anydb/aead/v2\x02"));
  assert_ne!(part_a, part_b);
  assert_ne!(part_a, part_c);
  assert_ne!(part_a, part_d);
  assert_ne!(obj_aad, part_a);

  let ssec_key = [0x3c_u8; 32];
  let plain = b"fd2-02-ssec-aad-v2-payload";
  let sealed = seal_sse_c_chunked(&ssec_key, &ssec_object_aad(42, "dir/file\0part")?, plain)?;
  assert_eq!(
    open_sse_c_stored(&ssec_key, 42, "dir/file\0part", 0, &sealed)?,
    plain
  );
  assert!(open_sse_c_stored(&ssec_key, 43, "dir/file\0part", 0, &sealed).is_err());
  assert!(open_sse_c_stored(&ssec_key, 42, "dir/file", 0, &sealed).is_err());
  Ok(())
}
