use core::{
  cell::{Cell, RefCell},
  pin::pin,
  time::Duration,
};
use std::{
  io::{BufRead, BufReader, Write},
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream},
  rc::Rc,
  thread::sleep as std_sleep,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::{CreateAccountReq, DkimKeyring, MailPlane};
use anydb_mail_server::MailServerConfig;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineMask, Epoch, TenantId};
use anydb_tenant::TenantPlane;
use hio::{Either, select};
use hio_exec::sleep;
use hio_sync::Notify;

pub(super) const SAMPLE_RAW_EML: &[u8] =
  b"From: sender@reclaim.example\r\nTo: alice@reclaim.example\r\nSubject: reclaim\r\n\r\nhello\r\n";

pub(super) const MAIL_KEYRING_SEED: [u8; 32] = [0x44_u8; 32];

pub(super) fn unix_now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_millis() as u64
}

pub(super) fn free_mail_port() -> u16 {
  if let Ok(sock) = TcpListener::bind(SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)) {
    return sock.local_addr().expect("v6 local addr").port();
  }
  TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
    .expect("v4 bind")
    .local_addr()
    .expect("v4 local addr")
    .port()
}

pub(super) struct PauseObjCtrl {
  pub(super) inner: MemObjStore,
  pub(super) pause_delete_after: Cell<Option<usize>>,
  pub(super) delete_call_cnt: Cell<usize>,
  pub(super) delete_cnt: Cell<usize>,
  pub(super) paused_on_delete: Cell<bool>,
  pub(super) pause_delete_hit: Notify,
  pub(super) fail_put_substr: RefCell<Option<String>>,
  pub(super) pause_put_substr: RefCell<Option<String>>,
  pub(super) hold_put: Cell<bool>,
  pub(super) paused_on_put: Cell<bool>,
  pub(super) pause_put_hit: Notify,
  pub(super) resume_put: Notify,
  pub(super) put_keys: RefCell<Vec<String>>,
}

impl PauseObjCtrl {
  fn new(inner: MemObjStore) -> Rc<Self> {
    Rc::new(Self {
      inner,
      pause_delete_after: Cell::new(None),
      delete_call_cnt: Cell::new(0),
      delete_cnt: Cell::new(0),
      paused_on_delete: Cell::new(false),
      pause_delete_hit: Notify::new(),
      fail_put_substr: RefCell::new(None),
      pause_put_substr: RefCell::new(None),
      hold_put: Cell::new(false),
      paused_on_put: Cell::new(false),
      pause_put_hit: Notify::new(),
      resume_put: Notify::new(),
      put_keys: RefCell::new(Vec::new()),
    })
  }
}

#[derive(Clone)]
pub(super) struct PauseObjStore {
  pub(super) ctrl: Rc<PauseObjCtrl>,
}

impl PauseObjStore {
  pub(super) fn new(inner: MemObjStore) -> (Self, Rc<PauseObjCtrl>) {
    let ctrl = PauseObjCtrl::new(inner);
    (
      Self {
        ctrl: Rc::clone(&ctrl),
      },
      ctrl,
    )
  }
}

impl ObjStore for PauseObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let key_str = key.as_str();
    if self
      .ctrl
      .fail_put_substr
      .borrow()
      .as_deref()
      .is_some_and(|pat| key_str.contains(pat))
    {
      return Err(ObjErr::Protocol(Box::from(
        "injected attachment put failure",
      )));
    }
    let should_pause = self
      .ctrl
      .pause_put_substr
      .borrow()
      .as_deref()
      .is_some_and(|pat| key_str.contains(pat));
    if should_pause {
      self.ctrl.paused_on_put.set(true);
      self.ctrl.pause_put_hit.notify_one();
      while self.ctrl.hold_put.get() {
        self.ctrl.resume_put.notified().await;
      }
    }
    let meta = self.ctrl.inner.put(key, data, cond).await?;
    self.ctrl.put_keys.borrow_mut().push(key_str.to_owned());
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.ctrl.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.ctrl.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.ctrl.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self
      .ctrl
      .delete_call_cnt
      .set(self.ctrl.delete_call_cnt.get().saturating_add(1));
    let should_pause = self
      .ctrl
      .pause_delete_after
      .get()
      .is_some_and(|limit| self.ctrl.delete_cnt.get() >= limit);
    if should_pause {
      self.ctrl.paused_on_delete.set(true);
      self.ctrl.pause_delete_hit.notify_one();
      let forever = Notify::new();
      forever.notified().await;
    }
    let removed = self.ctrl.inner.delete(key, cond).await?;
    if removed {
      self
        .ctrl
        .delete_cnt
        .set(self.ctrl.delete_cnt.get().saturating_add(1));
    }
    Ok(removed)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.ctrl.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.ctrl.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.ctrl.inner.fence_epoch(scope, epoch).await
  }
}

pub(super) async fn wait_flag(flag: &Cell<bool>, wake: &Notify, timeout: Duration, label: &str) {
  let mut deadline = pin!(sleep(timeout));
  while !flag.get() {
    let mut woken = pin!(wake.notified());
    let mut tick = pin!(sleep(Duration::from_millis(10)));
    let mut step = pin!(select(&mut woken, &mut tick));
    if matches!(select(&mut deadline, &mut step).await, Either::Left(())) {
      panic!("timed out waiting for {label}");
    }
  }
}

pub(super) async fn wait_all_missing(obj: &MemObjStore, key_li: &[String], timeout: Duration) {
  let mut deadline = pin!(sleep(timeout));
  loop {
    let mut all_gone = true;
    for key_str in key_li {
      let key = ObjKey::parse(key_str).expect("obj key");
      if !matches!(obj.get(&key).await, Err(ObjErr::NotFound)) {
        all_gone = false;
        break;
      }
    }
    if all_gone {
      return;
    }
    let mut tick = pin!(sleep(Duration::from_millis(20)));
    if matches!(select(&mut deadline, &mut tick).await, Either::Left(())) {
      panic!(
        "timed out waiting for background reclamation of {} objects",
        key_li.len()
      );
    }
  }
}

pub(super) async fn assert_present(obj: &MemObjStore, key_str: &str, label: &str) {
  let key = ObjKey::parse(key_str).expect("obj key");
  assert!(
    obj.get(&key).await.is_ok(),
    "expected {label} object {key_str} to remain present"
  );
}

pub(super) async fn setup_mailbox<O: ObjStore + Clone>(
  kv: &MemKvStore,
  obj: &O,
  domain_name: &str,
) -> (TenantId, u64) {
  let tenant_plane = TenantPlane::new(kv.clone()).expect("tenant plane");
  tenant_plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .expect("bootstrap root");
  let child = tenant_plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, "reclaim-tenant", None)
    .await
    .expect("create tenant");
  let tid = TenantId::new(child.tenant_id).expect("tenant id");

  let plane = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (dom, _) = plane
    .create_domain(tid, domain_name, 1, pool.pool_id, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tid, dom.domain_id, 2)
    .await
    .expect("verify domain");
  let acct = plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      local_part: "alice",
      password: b"pass",
      principal_id: Some(1),
      storage_quota_byte: 64 * 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("account");
  (tid, acct.account_id)
}

pub(super) fn mail_cfg_for_port(hostname: &str, port: u16) -> MailServerConfig {
  MailServerConfig {
    hostname: String::from(hostname),
    port_li: vec![port],
    bucket_resource_id: Some(1),
    ..MailServerConfig::default()
  }
}

pub(super) fn mail_keyring() -> DkimKeyring {
  DkimKeyring::with_key(1, MAIL_KEYRING_SEED)
}

pub(super) fn reclaim_prefix_for(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&sys_table_id::MAIL_MESSAGE.get().to_be_bytes());
  out.push(b'g');
  out
}

pub(super) fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  let mut end = prefix.to_vec();
  for idx in (0..end.len()).rev() {
    if end[idx] < u8::MAX {
      end[idx] = end[idx].saturating_add(1);
      end.truncate(idx.saturating_add(1));
      return end;
    }
  }
  end
}

pub(super) async fn reclaim_entry_cnt(kv: &MemKvStore, tenant_id: TenantId) -> usize {
  let prefix = reclaim_prefix_for(tenant_id);
  let end = prefix_end(&prefix);
  kv.scan(&KeyRange::forward(prefix, end, 16), None, None)
    .await
    .expect("scan reclaim entries")
    .len()
}

pub(super) async fn wait_reclaim_empty(kv: &MemKvStore, tenant_id: TenantId, timeout: Duration) {
  let prefix = reclaim_prefix_for(tenant_id);
  let end = prefix_end(&prefix);
  let mut deadline = pin!(sleep(timeout));
  loop {
    let entries = kv
      .scan(
        &KeyRange::forward(prefix.clone(), end.clone(), 16),
        None,
        None,
      )
      .await
      .expect("scan reclaim entries");
    if entries.is_empty() {
      return;
    }
    let mut tick = pin!(sleep(Duration::from_millis(20)));
    if matches!(select(&mut deadline, &mut tick).await, Either::Left(())) {
      panic!("timed out waiting for reclaim entries to clear");
    }
  }
}

pub(super) fn connect_with_retry(addr: SocketAddr) -> TcpStream {
  for _ in 0..160 {
    if let Ok(stream) = TcpStream::connect(addr) {
      let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
      let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
      return stream;
    }
    std_sleep(Duration::from_millis(25));
  }
  panic!("timed out connecting to {addr}");
}

pub(super) fn read_smtp_reply(reader: &mut BufReader<TcpStream>) -> Result<String, String> {
  let mut line = String::new();
  loop {
    line.clear();
    let n = reader.read_line(&mut line).map_err(|err| err.to_string())?;
    if n == 0 {
      return Err(String::from("unexpected EOF"));
    }
    if line.len() < 4 || line.as_bytes()[3] != b'-' {
      return Ok(line);
    }
  }
}

pub(super) fn send_smtp_sync(port: u16, rcpt: &str, subject: &str) -> Result<String, String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let mut writer = connect_with_retry(addr);
  let mut reader = BufReader::new(writer.try_clone().map_err(|err| err.to_string())?);
  let greeting = read_smtp_reply(&mut reader)?;
  if !greeting.starts_with("220 ") {
    return Err(greeting);
  }
  for cmd in [
    "EHLO reclaim.test\r\n".to_owned(),
    "MAIL FROM:<sender@outside.test>\r\n".to_owned(),
    format!("RCPT TO:<{rcpt}>\r\n"),
    "DATA\r\n".to_owned(),
  ] {
    writer
      .write_all(cmd.as_bytes())
      .map_err(|err| err.to_string())?;
    let resp = read_smtp_reply(&mut reader)?;
    if !(resp.starts_with("250 ") || resp.starts_with("354 ")) {
      let _ = writer.write_all(b"QUIT\r\n");
      return Err(resp);
    }
  }
  let msg = format!(
    "From: <sender@outside.test>\r\nTo: <{rcpt}>\r\nSubject: {subject}\r\n\r\nhello {subject}\r\n.\r\n"
  );
  writer
    .write_all(msg.as_bytes())
    .map_err(|err| err.to_string())?;
  let end_resp = read_smtp_reply(&mut reader)?;
  let _ = writer.write_all(b"QUIT\r\n");
  if end_resp.starts_with("250 ") {
    Ok(end_resp)
  } else {
    Err(end_resp)
  }
}

pub(super) async fn run_smtp_delivery_on_bg_thread(
  port: u16,
  rcpt: &str,
  subject: &str,
) -> Result<String, String> {
  let rcpt_owned = rcpt.to_owned();
  let subject_owned = subject.to_owned();
  hio::spawn_blocking(move || send_smtp_sync(port, &rcpt_owned, &subject_owned))
    .await
    .map_err(|err| format!("smtp client thread failed: {err}"))?
}
