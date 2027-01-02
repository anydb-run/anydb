//! Integration guard for the worker chunk codec policy (DF1_04).

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_worker_deploy::{
  BundleChunk, BundleManifest, ChunkEncoding, ChunkKind, DEFAULT_COMPAT_DATE, DeployErr,
  WorkerDeployer, chunk_crc32, decode_chunk, encode_chunk,
};
use crc32c_simd::crc32c;
use tier_codec::{
  CODEC_TAG_MASK, CodecKind, CodecPolicy, DefaultCodecPolicy, MIN_COMPRESS_INPUT_BYTES,
  TierProfile, pack_crc_frame,
};

const TEXT_ALPHABET: &[u8; 64] =
  b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

// Deterministic printable pseudo-random text with no repeated fragment.
fn pseudo_text(len: usize, seed: u64) -> Vec<u8> {
  let mut state = seed;
  (0..len)
    .map(|_| {
      state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
      TEXT_ALPHABET[((state >> 33) & 63) as usize]
    })
    .collect()
}

// Deterministic text whose LZ4 frame saves bytes, but well below the 10 percent gate.
fn mild_saving_text() -> Vec<u8> {
  const LEN: usize = 800;
  const FRAGMENT_LEN: usize = 32;
  let mut data = pseudo_text(LEN, 0x5EED_1234);
  let fragment = data[..FRAGMENT_LEN].to_vec();
  data[400..400 + FRAGMENT_LEN].copy_from_slice(&fragment);
  data[650..650 + FRAGMENT_LEN].copy_from_slice(&fragment);
  data
}

// Highly repetitive ASCII text and all-zero module bytes for the deploy path.
fn repetitive_esm() -> Vec<u8> {
  b"export const handler = () => new Response('ok');\n".repeat(48)
}

fn zero_wasm() -> Vec<u8> {
  vec![0_u8; 1024]
}

#[test]
fn compressible_text_payload_uses_lz4_frame_and_rejects_tamper() {
  let payload = repetitive_esm();
  assert!(payload.len() >= MIN_COMPRESS_INPUT_BYTES);

  for kind in [ChunkKind::Esm, ChunkKind::Text, ChunkKind::Json] {
    let (stored, encoding) = encode_chunk(&payload, kind).unwrap();
    assert_eq!(encoding, ChunkEncoding::Lz4);
    assert_eq!(
      stored.first().map(|&tag| tag & CODEC_TAG_MASK),
      Some(CodecKind::Lz4Fast.tag())
    );
    assert!(stored.len() < payload.len());
    // Stored frame bytes must clear the same 10 percent saving gate as CHUNK_CODEC_POLICY.
    assert!(stored.len().saturating_mul(10) <= payload.len().saturating_mul(9));
    assert_eq!(
      decode_chunk(&stored, encoding, payload.len() as u64).unwrap(),
      payload
    );

    let mut tampered = stored;
    let mid = tampered.len() / 2;
    tampered[mid] ^= 0xFF;
    assert!(matches!(
      decode_chunk(&tampered, ChunkEncoding::Lz4, payload.len() as u64),
      Err(DeployErr::Codec(_))
    ));
  }
}

#[test]
fn short_binary_and_high_entropy_payload_stay_identity() {
  let short_text = b"hi".to_vec();
  assert!(short_text.len() < MIN_COMPRESS_INPUT_BYTES);
  let zero_data = vec![0_u8; 4096];
  let noise_text = pseudo_text(512, 0xDEAD_BEEF);
  assert!(noise_text.len() >= MIN_COMPRESS_INPUT_BYTES);

  let raw_case_li: [(&[u8], ChunkKind); 6] = [
    (&short_text, ChunkKind::Esm),
    (&short_text, ChunkKind::Json),
    (&zero_data, ChunkKind::Wasm),
    (&zero_data, ChunkKind::Data),
    (&noise_text, ChunkKind::Text),
    (&noise_text, ChunkKind::Esm),
  ];

  for (payload, kind) in raw_case_li {
    let (stored, encoding) = encode_chunk(payload, kind).unwrap();
    assert_eq!(encoding, ChunkEncoding::Identity);
    assert_eq!(stored, payload);
    assert_eq!(
      decode_chunk(&stored, encoding, payload.len() as u64).unwrap(),
      payload
    );
  }
}

#[test]
fn sub_threshold_saving_text_falls_back_to_identity() {
  let payload = mild_saving_text();
  assert!(payload.len() >= MIN_COMPRESS_INPUT_BYTES);

  // The same payload passes the lenient default tier_codec gate with real byte savings,
  // proving that the 10 percent threshold inside tier_codec is what rejects it.
  let lenient_policy = DefaultCodecPolicy::new();
  let lenient = pack_crc_frame(&[], TierProfile::Hot, &payload, &lenient_policy, crc32c).unwrap();
  assert_eq!(
    lenient.first().map(|&tag| tag & CODEC_TAG_MASK),
    Some(CodecKind::Lz4Fast.tag())
  );
  let frame_len = lenient.len();
  let body_len = frame_len - 9;
  assert!(body_len < payload.len());
  assert!(lenient_policy.accepts_compressed(payload.len(), frame_len));
  assert!(
    !DefaultCodecPolicy::new()
      .with_min_saving_bps(1_000)
      .accepts_compressed(payload.len(), frame_len)
  );

  let (stored, encoding) = encode_chunk(&payload, ChunkKind::Text).unwrap();
  assert_eq!(encoding, ChunkEncoding::Identity);
  // The fallback returns the bare payload, not a Raw frame with its 5-byte tag and CRC header.
  assert_eq!(stored.len(), payload.len());
  assert_eq!(stored, payload);
  assert_eq!(
    decode_chunk(&stored, encoding, payload.len() as u64).unwrap(),
    payload
  );
}

#[hio::test]
async fn deploy_and_load_chunk_roundtrip_for_each_encoding() {
  let deployer = WorkerDeployer::new(MemObjStore::new(), KvCronStore::new(MemKvStore::new()));
  let esm = repetitive_esm();
  let noise_text = pseudo_text(512, 0x0BAD_F00D);
  let mild_text = mild_saving_text();
  let wasm = zero_wasm();

  let mut manifest = BundleManifest {
    tenant_id: 9,
    name: String::from("df1"),
    entry: String::from("index.js"),
    chunk_li: Vec::new(),
    binding_li: Vec::new(),
    bucket_li: Vec::new(),
    cron_li: Vec::new(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  };
  let payload_li = [
    ("index.js", ChunkKind::Esm, esm.clone()),
    ("noise.txt", ChunkKind::Text, noise_text.clone()),
    ("mild.txt", ChunkKind::Text, mild_text.clone()),
    ("mod.wasm", ChunkKind::Wasm, wasm.clone()),
  ];
  for (path, kind, bytes) in &payload_li {
    manifest.chunk_li.push(BundleChunk {
      path: String::from(*path),
      kind: *kind,
      size: bytes.len() as u64,
      crc32: chunk_crc32(bytes),
      encoding: ChunkEncoding::Identity,
    });
  }
  let upload_li: Vec<(String, Vec<u8>)> = payload_li
    .iter()
    .map(|(path, _, bytes)| (String::from(*path), bytes.clone()))
    .collect();

  let deployed = deployer
    .deploy(manifest, &upload_li, 1_700_000_000)
    .await
    .unwrap();
  let encoding_li: Vec<ChunkEncoding> = deployed
    .chunk_li
    .iter()
    .map(|chunk| chunk.encoding)
    .collect();
  assert_eq!(
    encoding_li,
    vec![
      ChunkEncoding::Lz4,
      ChunkEncoding::Identity,
      ChunkEncoding::Identity,
      ChunkEncoding::Identity,
    ]
  );

  let current = deployer.load_current(9, "df1").await.unwrap().unwrap();
  assert_eq!(current.etag, deployed.etag);
  assert_eq!(current.chunk_li, deployed.chunk_li);

  for (path, _, bytes) in &payload_li {
    let loaded = deployer
      .load_chunk(9, "df1", &deployed.etag, path)
      .await
      .unwrap();
    assert_eq!(&loaded, bytes);
  }
}
