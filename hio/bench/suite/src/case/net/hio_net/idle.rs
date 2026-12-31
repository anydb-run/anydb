//! 64-connection idle batch-watch wake scene using `IdleTcpSet` and its
//! zero-unpark `try_recv` / `try_send` / `rearm` fast path.

use hio_tcp::idle::IdleTcpSet;
use hio_trait::{ErrorKind, IdleEvent, IdleKey};

use super::*;

/// Fill byte written into the client echo buffer.
const PAYLOAD_BYTE: u8 = 0x42;

/// Number of readiness events harvested per `wait_ready` call.
const WAIT_BATCH_LEN: usize = 8;

/// Sixty-four mostly idle connections watched by one `IdleTcpSet`.
///
/// Each iteration wakes one parked socket, tries the inline non-blocking echo
/// fast path (`try_recv` + `try_send` + `rearm`), and falls back to `unpark` +
/// async I/O + `park` only when a full read/write hits `WouldBlock`.
pub(super) struct IdleWake64 {
  /// Runtime driving both ends on one core.
  rt: HioRt,
  /// Connected client streams.
  client_li: Vec<TcpStream<PlatDriver>>,
  /// Batch watch holding the parked server streams.
  set: Option<IdleTcpSet<PlatDriver>>,
}

impl IdleWake64 {
  /// Builds an empty case; connections are established once in `prep`.
  pub(super) fn new() -> Self {
    Self {
      rt: HioRt::new(),
      client_li: Vec::new(),
      set: None,
    }
  }
}

impl SyncCase for IdleWake64 {
  const NAME: &'static str = "hio";

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }

  fn prep(&mut self) {
    if !self.client_li.is_empty() {
      return;
    }
    let driver = Rc::clone(self.rt.driver());
    let (client_li, set) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let listener = TcpListener::bind(core.clone(), LOOPBACK).expect("bind idle wake");
      let addr = listener.local_addr().expect("idle wake addr");
      let mut set = IdleTcpSet::new(core.clone()).expect("idle set");
      let mut client_li = Vec::with_capacity(MULTI_CONN);
      for _ in 0..MULTI_CONN {
        let client = TcpStream::connect(core.clone(), addr)
          .await
          .expect("connect idle client");
        client.set_nodelay(true).expect("client nodelay");
        let (srv, _) = listener.accept().await.expect("accept idle srv");
        srv.set_nodelay(true).expect("srv nodelay");
        let _key = set
          .park(srv)
          .map_err(|(_, err)| err)
          .expect("park idle srv");
        client_li.push(client);
      }
      (client_li, set)
    });
    self.client_li = client_li;
    self.set = Some(set);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let mut client_li = take(&mut self.client_li);
    let mut set = self.set.take().expect("idle set");
    let (client_li, set, cbuf, sbuf) = self.rt.drive(async move {
      let mut cbuf = vec![PAYLOAD_BYTE; MSG];
      let mut sbuf = vec![0_u8; MSG];
      let cli = async move {
        for step in 0..iter {
          let sock = &mut client_li[(step as usize) % MULTI_CONN];
          let (res, back) = sock.write_all(cbuf).await;
          res.expect("idle client write");
          let (res, back) = sock.read_exact(back).await;
          res.expect("idle client read");
          cbuf = back;
        }
        (client_li, cbuf)
      };
      let srv = async move {
        let mut out = [IdleEvent {
          key: IdleKey::from_u64(0),
          hup: false,
        }; WAIT_BATCH_LEN];
        let mut done = 0u64;
        while done < iter {
          let cnt = set.wait_ready(&mut out).await.expect("wait ready");
          for ev in &out[..cnt] {
            let key = ev.key;
            // Fast path: non-blocking inline read+write without unparking when
            // all `MSG` bytes fit in one syscall pair.
            let mut read_cnt = 0usize;
            while read_cnt < MSG {
              match set.try_recv(key, &mut sbuf[read_cnt..MSG]) {
                Ok(0) => panic!("unexpected EOF in idle_wake"),
                Ok(n) => read_cnt += n,
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) => panic!("idle srv try_recv: {err}"),
              }
            }
            let mut sent_cnt = 0usize;
            if read_cnt == MSG {
              while sent_cnt < MSG {
                match set.try_send(key, &sbuf[sent_cnt..MSG]) {
                  Ok(0) => panic!("zero send in idle_wake"),
                  Ok(n) => sent_cnt += n,
                  Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                  Err(err) => panic!("idle srv try_send: {err}"),
                }
              }
            }
            if read_cnt == MSG && sent_cnt == MSG {
              set.rearm(key).expect("rearm idle handle");
              done += 1;
              continue;
            }
            let mut sock = set.unpark(key).expect("unpark handle");
            if read_cnt < MSG {
              let rem_buf = vec![0_u8; MSG - read_cnt];
              let (res, back) = sock.read_exact(rem_buf).await;
              res.expect("idle srv read");
              sbuf[read_cnt..MSG].copy_from_slice(&back[..MSG - read_cnt]);
            }
            if sent_cnt == 0 {
              let (res, back) = sock.write_all(sbuf).await;
              res.expect("idle srv write");
              sbuf = back;
            } else if sent_cnt < MSG {
              let (res, _) = sock.write_all(sbuf[sent_cnt..MSG].to_vec()).await;
              res.expect("idle srv write tail");
            }
            let _ = set
              .park(sock)
              .map_err(|(_, err)| err)
              .expect("repark handle");
            done += 1;
          }
        }
        (set, sbuf)
      };
      let ((client_li, cbuf), (set, sbuf)) = hio::join(cli, srv).await;
      (client_li, set, cbuf, sbuf)
    });
    black_box(cbuf.as_init());
    black_box(sbuf.as_init());
    self.client_li = client_li;
    self.set = Some(set);
    iter
  }
}
