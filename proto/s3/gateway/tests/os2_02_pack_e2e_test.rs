//! OS2_02 layer-3 end-to-end tests: `Placement::Pack` (16 KiB..1 MiB) over the real SigV4 HTTP
//! gateway, micro-batch group commit, zero-copy pack reference accounting, and pack compaction.

mod common;
#[path = "common/pack_intent.rs"]
mod pack_intent;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use std::net::SocketAddr;

use anydb_base::crypto::{md5, sha256};
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  INLINE_MAX_BYTE, ObjectCurrentRecord, PACK_MAX_BYTE, PackCatalogRecord, Placement,
  key::{object_current_key, pack_catalog_key, pack_obj_ref_bucket_blob_range},
};
use anydb_s3_gateway::{
  S3GatewayCfg, S3Store, bind_s3_gateway,
  checksum::{SseKeyProvider, base64_encode},
  meta::{BlobEntry, blob_entry_key},
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::spawn_local;
use pack_intent::expire_retired_pack_intents;
use pack_store::PackMemObjStore;

fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(31))
    .collect()
}

fn volume_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key")
}

async fn load_cur(kv: &MemKvStore, bucket_id: u64, key: &str) -> ObjectCurrentRecord {
  let ck = object_current_key(bucket_id, key);
  let raw = kv.get(&ck, None, None).await.expect("kv").expect("row");
  icode::decode(&raw).expect("decode ObjectCurrentRecord")
}

async fn load_catalog(kv: &MemKvStore, pack_id: u64) -> Option<PackCatalogRecord> {
  let ck = pack_catalog_key(pack_id);
  let raw = kv.get(&ck, None, None).await.expect("kv");
  raw.map(|r| icode::decode(&r).expect("decode PackCatalogRecord"))
}

async fn load_blob_entry(kv: &MemKvStore, blob_id: u64) -> Option<BlobEntry> {
  let bk = blob_entry_key(blob_id);
  let raw = kv.get(&bk, None, None).await.expect("kv");
  raw.map(|r| icode::decode(&r).expect("decode BlobEntry"))
}

async fn live_byte_of(kv: &MemKvStore, pack_id: u64) -> u64 {
  let cat = load_catalog(kv, pack_id).await.expect("catalog");
  cat.live_byte
}

async fn req(
  addr: SocketAddr,
  method: &str,
  path: &str,
  creds: (&str, &[u8]),
  hdrs: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  let host = addr.to_string();
  send_signed((addr, &host), method, path, creds, hdrs, body).await
}

async fn copy_obj(addr: SocketAddr, dst: &str, src: &str, creds: (&str, &[u8])) -> HttpResp {
  req(addr, "PUT", dst, creds, &[("x-amz-copy-source", src)], b"").await
}

async fn assert_pack_cur(kv: &MemKvStore, bid: u64, key: &str) -> (u64, u64, u64) {
  let cur = load_cur(kv, bid, key).await;
  assert_eq!(cur.placement, Placement::Pack, "{key} must be packed");
  let br = cur.blob_ref.expect("blob_ref");
  assert!(br.packed, "{key} must carry packed=true");
  (br.pack_id, br.blob_id, br.len)
}

fn spawn_gateway(
  kv: MemKvStore,
  obj: PackMemObjStore,
  sse: bool,
  batch: Option<(usize, u64)>,
) -> (SocketAddr, Shutdown, hio::JoinHandle<()>) {
  let provider = sse.then(|| SseKeyProvider::with_local_master_key(1, [0x41_u8; 32]).expect("sse"));
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    cleanup_sweep_interval: None,
    sse_key_provider: provider,
    ..S3GatewayCfg::default()
  };
  let stop = Shutdown::new();
  let bind_addr = "127.0.0.1:0".parse().expect("addr");
  let bound = bind_s3_gateway(bind_addr, kv, obj, cfg, stop.clone()).expect("bind");
  if let Some((target, ms)) = batch {
    bound.store().set_pack_batch_cfg(target, ms);
  }
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  (addr, stop, srv)
}

async fn put_batch(addr: SocketAddr, ak: &str, sk: &[u8], items: Vec<(String, Vec<u8>)>) {
  let mut tasks = Vec::with_capacity(items.len());
  for (path, body) in items {
    let (ak_c, sk_c) = (ak.to_owned(), sk.to_vec());
    tasks.push(spawn_local(async move {
      req(addr, "PUT", &path, (&ak_c, &sk_c), &[], &body).await
    }));
  }
  for task in tasks {
    let resp = task.await.expect("join put");
    assert_eq!(resp.status, 200, "PUT failed: {}", resp.body_str());
  }
}

async fn assert_get_and_range(
  addr: SocketAddr,
  path: &str,
  creds: (&str, &[u8]),
  payload: &[u8],
  start: usize,
  end: usize,
) {
  let got = req(addr, "GET", path, creds, &[], b"").await;
  assert_eq!(got.status, 200, "GET {path} failed: {}", got.body_str());
  assert_eq!(sha256(&got.body), sha256(payload), "{path} digest");
  let range_val = format!("bytes={start}-{end}");
  let hdrs = [("range", range_val.as_str())];
  let ranged = req(addr, "GET", path, creds, &hdrs, b"").await;
  assert_eq!(
    ranged.status,
    206,
    "Range {path} failed: {}",
    ranged.body_str()
  );
  assert_eq!(ranged.body, payload[start..=end].to_vec(), "{path} range");
}

struct Harness {
  kv: MemKvStore,
  obj: PackMemObjStore,
  plane: TenantPlane<MemKvStore>,
  tid: TenantId,
  addr: SocketAddr,
  ak: String,
  sk: Vec<u8>,
  stop: Shutdown,
  srv: hio::JoinHandle<()>,
}

impl Harness {
  /// Boots one tenant owner plus a gateway over a fresh in-memory KV and object store.
  async fn start(
    name: &str,
    slug: &str,
    secret: &[u8],
    sse: bool,
    batch: Option<(usize, u64)>,
  ) -> Self {
    let kv = MemKvStore::new();
    let obj = PackMemObjStore::default();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, name, slug, secret).await;
    let (addr, stop, srv) = spawn_gateway(kv.clone(), obj.clone(), sse, batch);
    Self {
      kv,
      obj,
      plane,
      tid,
      addr,
      ak,
      sk,
      stop,
      srv,
    }
  }

  fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, self.sk.as_slice())
  }

  async fn bucket(&self, bkt: &str) -> u64 {
    let path = format!("/{bkt}");
    let resp = req(self.addr, "PUT", &path, self.creds(), &[], b"").await;
    assert_eq!(resp.status, 200, "create bucket {bkt} failed");
    let res = self
      .plane
      .resource_by_name(self.tid, "default", EngineId::S3.get(), bkt)
      .await
      .expect("res")
      .expect("bucket");
    res.resource_id
  }

  async fn shutdown(self) {
    self.stop.trigger();
    let _ = self.srv.await;
  }
}

#[hio::test]
async fn os2_02_pack_placement_boundaries_and_packed_sse_reads() {
  let h = Harness::start("pack-tier", "packtier", b"secret-pack-tier", true, None).await;
  let addr = h.addr;
  let creds = h.creds();
  let bid = h.bucket("tier-bkt").await;
  let inline_max = INLINE_MAX_BYTE as usize;
  let pack_max = PACK_MAX_BYTE as usize;

  // 1. Exact 16384 B stays inline with zero ObjStore writes.
  let body = make_payload(1, inline_max);
  req(addr, "PUT", "/tier-bkt/inline.bin", creds, &[], &body).await;
  assert_eq!(h.obj.puts.get(), 0);
  assert_eq!(h.obj.packed_batch_puts.get(), 0);
  let cur = load_cur(&h.kv, bid, "inline.bin").await;
  assert_eq!(cur.placement, Placement::Inline);
  assert!(cur.blob_ref.is_none());

  // 2. 16385 B .. 1048576 B is packed with a real pack_id.
  let body = make_payload(2, inline_max + 1);
  req(addr, "PUT", "/tier-bkt/over16k.bin", creds, &[], &body).await;
  let (pack_id, _, br_len) = assert_pack_cur(&h.kv, bid, "over16k.bin").await;
  assert_ne!(pack_id, 0);
  assert_eq!(br_len, (inline_max + 1) as u64);
  let cat = load_catalog(&h.kv, pack_id).await.expect("catalog");
  assert_eq!(cat.live_byte, (inline_max + 1) as u64);

  let body = make_payload(3, pack_max);
  req(addr, "PUT", "/tier-bkt/exact1m.bin", creds, &[], &body).await;
  let (_, _, br_1m_len) = assert_pack_cur(&h.kv, bid, "exact1m.bin").await;
  assert_eq!(br_1m_len, pack_max as u64);

  // 3. 1048577 B is striped and keeps packed == false.
  let body = make_payload(4, pack_max + 1);
  req(addr, "PUT", "/tier-bkt/over1m.bin", creds, &[], &body).await;
  let cur = load_cur(&h.kv, bid, "over1m.bin").await;
  assert_eq!(cur.placement, Placement::Strip);
  assert!(!cur.blob_ref.expect("blob_ref over1m").packed);

  // 4. SSE-S3 payload whose sealed container crosses 16 KiB spills into Pack.
  let sse_hdrs = [("x-amz-server-side-encryption", "AES256")];
  let sse_plain = make_payload(5, inline_max - 52 + 1);
  req(
    addr,
    "PUT",
    "/tier-bkt/sse-spill.bin",
    creds,
    &sse_hdrs,
    &sse_plain,
  )
  .await;
  let (_, _, br_sse_len) = assert_pack_cur(&h.kv, bid, "sse-spill.bin").await;
  assert_eq!(br_sse_len, (inline_max + 1) as u64);
  let got = req(addr, "GET", "/tier-bkt/sse-spill.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, sse_plain);

  // 5. 64 KiB SSE-C payload sealed into Pack, full GET and Range decryption.
  let ssec_key = [0x77_u8; 32];
  let key_b64 = base64_encode(&ssec_key);
  let md5_b64 = base64_encode(&md5(&ssec_key));
  let ssec_hdrs = [
    ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
    (
      "x-amz-server-side-encryption-customer-key",
      key_b64.as_str(),
    ),
    (
      "x-amz-server-side-encryption-customer-key-md5",
      md5_b64.as_str(),
    ),
  ];
  let p_ssec = make_payload(6, 64 * 1024);
  let ssec_path = "/tier-bkt/ssec64k.bin";
  req(addr, "PUT", ssec_path, creds, &ssec_hdrs, &p_ssec).await;
  let (ssec_pack_id, ..) = assert_pack_cur(&h.kv, bid, "ssec64k.bin").await;
  assert_ne!(ssec_pack_id, 0);

  let got = req(addr, "GET", ssec_path, creds, &ssec_hdrs, b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, p_ssec);

  let mut range_hdrs: Vec<(&str, &str)> = ssec_hdrs.to_vec();
  range_hdrs.push(("range", "bytes=1000-5191"));
  let ranged = req(addr, "GET", ssec_path, creds, &range_hdrs, b"").await;
  assert_eq!(ranged.status, 206);
  assert_eq!(ranged.body, p_ssec[1000..=5191].to_vec());

  // 6. Packed plaintext GET uses one-hop needle reads only.
  let got_plain = req(addr, "GET", "/tier-bkt/over16k.bin", creds, &[], b"").await;
  assert_eq!(got_plain.status, 200);
  assert_eq!(got_plain.body, make_payload(2, inline_max + 1));
  assert_eq!(h.obj.full_gets.get(), 0);
  assert!(h.obj.needle_gets.get() > 0);

  h.shutdown().await;
}

#[hio::test]
async fn os2_02_pack_batch_group_commit_and_one_hop_reads() {
  let batch = Some((8 * 1024 * 1024, 200));
  let h = Harness::start("pack-batch", "packbatch", b"secret-sb", false, batch).await;
  let addr = h.addr;
  let creds = h.creds();
  let bid = h.bucket("batch-bkt").await;

  let payloads: Vec<Vec<u8>> = (0..100_u32)
    .map(|i| make_payload(i as u8, 64 * 1024))
    .collect();
  let items = payloads
    .iter()
    .enumerate()
    .map(|(i, p)| (format!("/batch-bkt/k{i:03}.bin"), p.clone()))
    .collect();
  put_batch(addr, &h.ak, &h.sk, items).await;

  let batch_puts = h.obj.packed_batch_puts.get();
  assert!(batch_puts <= 2, "expected group commit: {batch_puts}");

  for (i, payload) in payloads.iter().enumerate() {
    let key = format!("k{i:03}.bin");
    let cur = load_cur(&h.kv, bid, &key).await;
    assert_eq!(cur.placement, Placement::Pack, "{key} must be packed");
    let bref = cur.blob_ref.expect("blob_ref");
    assert!(bref.packed, "{key} must carry packed=true");
    assert_ne!(bref.pack_id, 0, "{key} must carry a real pack_id");
    assert_get_and_range(
      addr,
      &format!("/batch-bkt/{key}"),
      creds,
      payload,
      100,
      4195,
    )
    .await;
  }
  assert!(h.obj.needle_gets.get() >= payloads.len() as u64);
  assert!(h.obj.needle_range_reads.get() >= payloads.len() as u64);
  assert_eq!(h.obj.full_gets.get(), 0, "no whole-volume reads allowed");

  h.shutdown().await;
}

#[hio::test]
async fn os2_02_pack_zero_copy_copy_delete_and_overwrite_accounting() {
  let h = Harness::start("pack-copy", "packcopy", b"secret-sc", false, None).await;
  let addr = h.addr;
  let creds = h.creds();
  let src_bid = h.bucket("src-bkt").await;
  let dst_bid = h.bucket("dst-bkt").await;

  let payload = make_payload(9, 64 * 1024);
  req(addr, "PUT", "/src-bkt/obj.bin", creds, &[], &payload).await;
  let (pack_id, blob_id, bref_len) = assert_pack_cur(&h.kv, src_bid, "obj.bin").await;
  let batch_puts = h.obj.packed_batch_puts.get();
  let live = live_byte_of(&h.kv, pack_id).await;
  assert_eq!(live, bref_len);

  // 1. Same-bucket zero-copy copy keeps live_byte and issues no pack write.
  let same = copy_obj(addr, "/src-bkt/same.bin", "/src-bkt/obj.bin", creds).await;
  assert_eq!(same.status, 200, "same copy failed: {}", same.body_str());
  assert_eq!(h.obj.packed_batch_puts.get(), batch_puts);
  assert_eq!(live_byte_of(&h.kv, pack_id).await, live);
  let entry = load_blob_entry(&h.kv, blob_id).await.expect("entry");
  assert_eq!(entry.ref_cnt, 2);

  // 2. Cross-bucket zero-copy copy also keeps live_byte and issues no pack write.
  let cross = copy_obj(addr, "/dst-bkt/cross.bin", "/src-bkt/obj.bin", creds).await;
  assert_eq!(cross.status, 200, "cross copy failed: {}", cross.body_str());
  assert_eq!(h.obj.packed_batch_puts.get(), batch_puts);
  assert_eq!(live_byte_of(&h.kv, pack_id).await, live);
  let entry = load_blob_entry(&h.kv, blob_id).await.expect("entry");
  assert_eq!(entry.ref_cnt, 3);
  let dst_cur = load_cur(&h.kv, dst_bid, "cross.bin").await;
  assert_eq!(dst_cur.blob_ref.expect("dst blob_ref").pack_id, pack_id);

  // 3. Deleting the source keeps both targets readable with live_byte intact.
  assert_eq!(
    req(addr, "DELETE", "/src-bkt/obj.bin", creds, &[], b"")
      .await
      .status,
    204
  );
  assert_eq!(live_byte_of(&h.kv, pack_id).await, live);
  let entry = load_blob_entry(&h.kv, blob_id).await.expect("entry");
  assert_eq!(entry.ref_cnt, 2);
  for (bkt, key) in [("src-bkt", "same.bin"), ("dst-bkt", "cross.bin")] {
    let got = req(addr, "GET", &format!("/{bkt}/{key}"), creds, &[], b"").await;
    assert_eq!(got.status, 200, "GET {bkt}/{key} failed");
    assert_eq!(sha256(&got.body), sha256(&payload));
  }
  let (s_src, e_src) = pack_obj_ref_bucket_blob_range(pack_id, blob_id, src_bid);
  let held = h
    .kv
    .scan(
      &KeyRange::forward(s_src.clone(), e_src.clone(), 8),
      None,
      None,
    )
    .await
    .expect("kv");
  assert!(!held.is_empty(), "copy still holds a source pack_obj_ref");

  // 4. Deleting the same-bucket copy drops the source pack_obj_ref but keeps live_byte.
  assert_eq!(
    req(addr, "DELETE", "/src-bkt/same.bin", creds, &[], b"")
      .await
      .status,
    204
  );
  let entry = load_blob_entry(&h.kv, blob_id).await.expect("entry");
  assert_eq!(entry.ref_cnt, 1);
  assert_eq!(live_byte_of(&h.kv, pack_id).await, live);
  let held = h
    .kv
    .scan(&KeyRange::forward(s_src, e_src, 8), None, None)
    .await
    .expect("kv");
  assert!(held.is_empty(), "source pack_obj_ref must be released");

  // 5. Deleting the last reference zeroes live_byte and retires the pack volume.
  let deletes_before = h.obj.deletes.get();
  assert_eq!(
    req(addr, "DELETE", "/dst-bkt/cross.bin", creds, &[], b"")
      .await
      .status,
    204
  );
  assert!(load_blob_entry(&h.kv, blob_id).await.is_none());
  assert!(load_catalog(&h.kv, pack_id).await.is_none());
  let (s_dst, e_dst) = pack_obj_ref_bucket_blob_range(pack_id, blob_id, dst_bid);
  let held = h
    .kv
    .scan(&KeyRange::forward(s_dst, e_dst, 8), None, None)
    .await
    .expect("kv");
  assert!(held.is_empty());
  expire_retired_pack_intents(&h.kv).await;
  let sweeper = S3Store::new(h.kv.clone(), h.obj.clone()).expect("sweeper");
  sweeper.flush_retired_packs().await.expect("flush retired");
  assert!(h.obj.deletes.get() > deletes_before, "empty pack deleted");
  let volume = volume_key(pack_id);
  assert!(matches!(h.obj.head(&volume).await, Err(ObjErr::NotFound)));

  // 6. Overwriting a packed object releases the old volume cleanly.
  let first = make_payload(10, 64 * 1024);
  req(addr, "PUT", "/dst-bkt/over.bin", creds, &[], &first).await;
  let old_cur = load_cur(&h.kv, dst_bid, "over.bin").await;
  let old_pack = old_cur.blob_ref.expect("old blob_ref").pack_id;
  let second = make_payload(11, 64 * 1024);
  req(addr, "PUT", "/dst-bkt/over.bin", creds, &[], &second).await;
  let new_cur = load_cur(&h.kv, dst_bid, "over.bin").await;
  let new_pack = new_cur.blob_ref.expect("new blob_ref").pack_id;
  assert_ne!(old_pack, new_pack);
  assert!(load_catalog(&h.kv, old_pack).await.is_none());
  assert!(load_catalog(&h.kv, new_pack).await.is_some());
  let got = req(addr, "GET", "/dst-bkt/over.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body, second);

  h.shutdown().await;
}

#[hio::test]
async fn os2_02_pack_compaction_rewrites_survivors() {
  let batch = Some((8 * 1024 * 1024, 200));
  let h = Harness::start("pack-comp", "packcomp", b"secret-pc", false, batch).await;
  let addr = h.addr;
  let creds = h.creds();
  let src_bid = h.bucket("cp-src").await;
  let dst_bid = h.bucket("cp-dst").await;

  let payloads: Vec<Vec<u8>> = (0..10_u32)
    .map(|i| make_payload(20 + i as u8, 64 * 1024))
    .collect();
  let items = payloads
    .iter()
    .enumerate()
    .map(|(i, p)| (format!("/cp-src/k{i}"), p.clone()))
    .collect();
  put_batch(addr, &h.ak, &h.sk, items).await;
  assert_eq!(h.obj.packed_batch_puts.get(), 1);

  let first = load_cur(&h.kv, src_bid, "k0").await;
  let old_pack = first.blob_ref.expect("blob_ref").pack_id;
  for i in 1..10_usize {
    let cur = load_cur(&h.kv, src_bid, &format!("k{i}")).await;
    let bref = cur.blob_ref.expect("blob_ref");
    assert_eq!(bref.pack_id, old_pack, "batch needles share one pack");
  }

  // Cross-bucket zero-copy copy makes `k0` survive in a second bucket.
  let survivor = copy_obj(addr, "/cp-dst/survivor", "/cp-src/k0", creds).await;
  assert_eq!(survivor.status, 200, "copy failed: {}", survivor.body_str());

  // Deleting 8 of 10 objects leaves 20% live bytes in the volume.
  for i in 1..9_usize {
    let path = format!("/cp-src/k{i}");
    assert_eq!(
      req(addr, "DELETE", &path, creds, &[], b"").await.status,
      204
    );
  }
  let cat = load_catalog(&h.kv, old_pack).await.expect("catalog");
  assert_eq!(cat.live_byte, 2 * 64 * 1024);
  assert!(cat.live_byte * 100 <= cat.total_byte * 50);

  let (kv, obj) = (h.kv.clone(), h.obj.clone());
  let (ak, sk) = (h.ak.clone(), h.sk.clone());
  h.shutdown().await;

  // Compact through a fresh per-core store over the same KV and object backends.
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");
  let compacted = store.compact_low_live_packs(50, 16).await;
  let compacted = compacted.expect("compact low-live packs");
  assert_eq!(compacted.len(), 1, "exactly one volume compacted");
  let new_pack = compacted[0];
  assert_ne!(new_pack, old_pack);
  assert_eq!(obj.compacts.get(), 1);
  assert!(load_catalog(&kv, old_pack).await.is_none());
  expire_retired_pack_intents(&kv).await;
  store
    .flush_retired_packs()
    .await
    .expect("flush retired packs");
  let old_volume = volume_key(old_pack);
  assert!(matches!(obj.head(&old_volume).await, Err(ObjErr::NotFound)));
  let new_cat = load_catalog(&kv, new_pack).await.expect("new catalog");
  assert_eq!(new_cat.live_byte, 2 * 64 * 1024);

  for (bid, key) in [(src_bid, "k0"), (src_bid, "k9"), (dst_bid, "survivor")] {
    let cur = load_cur(&kv, bid, key).await;
    let bref = cur.blob_ref.expect("blob_ref");
    assert!(bref.packed);
    assert_eq!(bref.pack_id, new_pack, "{key} must move to the new pack");
  }

  // Survivors remain readable through a restarted gateway on the same backends.
  let (addr2, stop2, srv2) = spawn_gateway(kv, obj, false, None);
  let creds2 = (ak.as_str(), sk.as_slice());
  for (bkt, key, idx) in [
    ("cp-src", "k0", 0usize),
    ("cp-src", "k9", 9usize),
    ("cp-dst", "survivor", 0usize),
  ] {
    assert_get_and_range(
      addr2,
      &format!("/{bkt}/{key}"),
      creds2,
      &payloads[idx],
      4096,
      65535,
    )
    .await;
  }
  stop2.trigger();
  let _ = srv2.await;
}
