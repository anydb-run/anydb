//! Allocation gate: steady-state wire dispatch, frame encoding and the inline
//! idle scratch buffer stay off the heap.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{alloc::System, borrow::Cow, io, net::Ipv4Addr, rc::Rc};

use anydb_base::{Error as BaseError, Oid, SqlType};
use anydb_engine_spi::{
  DehydratedOverlay, HandshakeOutcome, IdleParkReq, IdleSessionSpi, InlineOutcome,
  ProtocolServerSpi, RawConn, RunOutcome,
};
use anydb_net::{CoreCfg, CoreServer, IdleTls, ListenerCfg, NetListener, ResumedConn};
use anydb_pg_net::Shutdown;
use anydb_pg_proto::{BeMessage, DataRowFieldList, FieldDescription, FormatCode};
use anydb_pg_server::{PrepTable, WireScratch, prep_upsert};
use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  net::current_net_core,
  select,
  sync::AbortToken,
  tcp::TcpStream,
  time::{sleep, timeout},
  try_join,
};

thread_local! {
  /// Whether the current thread records allocation events.
  static ARMED: Cell<bool> = const { Cell::new(false) };
  /// Allocation events recorded while armed.
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Forwards to [`System`] while counting allocation events.
struct Counting;

// SAFETY: every method forwards to `System` with the same layout and returns
// its pointer unchanged; the bookkeeping only touches thread-local cells.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.dealloc(ptr, layout) };
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record();
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Records one allocation event while armed.
fn record() {
  let armed = ARMED.try_with(Cell::get).unwrap_or(false);
  if armed {
    let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
  }
}

/// Arms the counter and returns the current event count.
fn arm() -> usize {
  let base = ALLOC_CNT.with(Cell::get);
  ARMED.with(|armed| armed.set(true));
  base
}

/// Disarms the counter and returns the events observed since [`arm`].
fn disarm(base: usize) -> usize {
  ARMED.with(|armed| armed.set(false));
  ALLOC_CNT.with(Cell::get) - base
}

/// Long statement text, deliberately beyond the inline string capacity.
const LONG_STMT: &str = "prepared_statement_name_longer_than_23";

/// Long SQL text so the prepared entry always owns a heap string.
const LONG_SQL: &str = "SELECT id, name, payload FROM catalog_items WHERE tenant = $1";

#[test]
fn steady_state_dispatch_and_encoding_do_not_allocate() {
  let oid_li = [Oid::new(23), Oid::new(25), Oid::new(16)];
  let param_fmt = [FormatCode::Text, FormatCode::Binary, FormatCode::Text];
  let result_fmt = [FormatCode::Text];
  let val_li = [Some(&b"7"[..]), Some(&b"\0\0\0\x09"[..]), None];

  // Warm every scratch buffer so its capacity covers the working set.
  let mut scratch = WireScratch::new();
  for _ in 0..4 {
    scratch.load_param_oid(&oid_li);
    scratch.load_format(&param_fmt, &result_fmt);
    scratch.load_value(&val_li);
  }
  assert_eq!(scratch.param_oid().len(), 3);
  assert_eq!(scratch.param_value()[1], Some(b"\0\0\0\x09".to_vec()));

  // Warm the prepared table with the same long key the client re-parses.
  let mut prep = PrepTable::default();
  prep_upsert(&mut prep, LONG_STMT, LONG_SQL, scratch.param_oid());
  assert_eq!(prep.len(), 1);

  // Warm the encoder over the row shapes exercised by `Execute`.
  let field_li = [
    FieldDescription::new("id", SqlType::Int4, FormatCode::Binary),
    FieldDescription::new("name", SqlType::Text, FormatCode::Text),
  ];
  let row_li: [Option<&[u8]>; 2] = [Some(&b"\0\0\0\x07"[..]), Some(&b"alice"[..])];
  let row: DataRowFieldList<'_> = Cow::Borrowed(&row_li);
  let mut wire = Vec::with_capacity(256);
  for _ in 0..4 {
    wire.clear();
    BeMessage::RowDescription(Cow::Borrowed(&field_li))
      .encode(&mut wire)
      .expect("row description");
    BeMessage::DataRow(Cow::Borrowed(row.as_ref()))
      .encode(&mut wire)
      .expect("data row");
  }

  let base = arm();
  for _ in 0..1_000 {
    scratch.load_param_oid(&oid_li);
    scratch.load_format(&param_fmt, &result_fmt);
    scratch.load_value(&val_li);
    prep_upsert(&mut prep, LONG_STMT, LONG_SQL, scratch.param_oid());
    wire.clear();
    BeMessage::RowDescription(Cow::Borrowed(&field_li))
      .encode(&mut wire)
      .expect("row description");
    BeMessage::DataRow(Cow::Borrowed(row.as_ref()))
      .encode(&mut wire)
      .expect("data row");
  }
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "steady-state dispatch and encoding allocated {alloc_cnt} times"
  );
}

/// Parked protocol state of the inline mock.
struct InlineIdle;

impl IdleSessionSpi for InlineIdle {
  fn can_dehydrate(&self) -> bool {
    true
  }

  fn idle_deadline_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _overlay: DehydratedOverlay) -> Result<(), BaseError> {
    Ok(())
  }
}

/// Active connection of the inline mock.
struct InlineConn {
  /// Plain transport.
  io: TcpStream,
  /// Bytes carried over from a failed inline attempt.
  prefix: Vec<u8>,
}

/// Mock handler that records the inline transmit scratch buffer.
struct InlineHandler {
  /// Address of the scratch buffer at handler entry.
  ptr_li: Rc<RefCell<Vec<usize>>>,
  /// Capacity of the scratch buffer at handler entry.
  cap_li: Rc<RefCell<Vec<usize>>>,
}

impl ProtocolServerSpi for InlineHandler {
  type Conn = InlineConn;
  type Idle = InlineIdle;
  type CancelKeyMeta = ();

  async fn handshake(&self, raw: RawConn) -> Result<HandshakeOutcome<Self::Conn>, BaseError> {
    match raw {
      RawConn::Tcp(io, _peer) => Ok(HandshakeOutcome::Conn(InlineConn {
        io,
        prefix: Vec::new(),
      })),
      RawConn::Uds(_) => Err(BaseError::Protocol("inline mock accepts TCP only")),
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let mut got = conn.prefix;
    while got.is_empty() {
      let (res, buf) = conn.io.read(vec![0_u8; 1]).await;
      if !matches!(res, Ok(1)) {
        return RunOutcome::Closed(0);
      }
      got.push(buf[0]);
    }
    if conn.io.write_all(got[..1].to_vec()).await.0.is_err() {
      return RunOutcome::Closed(0);
    }
    if !idle_park_delay.is_zero() {
      let _ = select(sleep(idle_park_delay), abort.aborted()).await;
    }
    if abort.is_aborted() {
      return RunOutcome::Closed(0);
    }
    RunOutcome::Idle(IdleParkReq {
      id: 0,
      io: conn.io,
      tls: IdleTls::Plain,
      abort,
      session: InlineIdle,
      deep_at_ms: 0,
    })
  }

  async fn resume(&self, idle: ResumedConn<Self::Idle>) -> Result<Self::Conn, BaseError> {
    Ok(InlineConn {
      io: idle.io,
      prefix: idle.rx_prefix,
    })
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    self.ptr_li.borrow_mut().push(tx_buf.as_ptr() as usize);
    self.cap_li.borrow_mut().push(tx_buf.capacity());
    if rx_buf.first() == Some(&b'I') {
      tx_buf.extend_from_slice(b"inline");
      InlineOutcome::Handled { consumed: 1 }
    } else {
      InlineOutcome::Unpark
    }
  }
}

#[hio::test]
async fn core_server_inline_reuses_the_transmit_scratch() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let ptr_li = Rc::new(RefCell::new(Vec::new()));
  let cap_li = Rc::new(RefCell::new(Vec::new()));
  let handler = InlineHandler {
    ptr_li: Rc::clone(&ptr_li),
    cap_li: Rc::clone(&cap_li),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let mut server =
    CoreServer::new(listener, handler, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = server.stat();
  let server_task = async move { server.run().await.map_err(io::Error::other) };
  let client_stop = stop.clone();
  let client_task = async move {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    io.write_all(b"a".to_vec()).await.0?;
    let (res, echo) = io.read(vec![0_u8; 1]).await;
    res?;
    assert_eq!(&echo[..1], b"a");
    let mut parked = 0;
    while stat.idle() != 1 && parked < 400 {
      sleep(Duration::from_millis(5)).await;
      parked += 1;
    }
    assert_eq!(stat.idle(), 1, "the connection must park");
    for _ in 0..3 {
      io.write_all(b"I".to_vec()).await.0?;
      let (res, buf) = io.read(vec![0_u8; 6]).await;
      res?;
      assert_eq!(&buf[..6], b"inline");
    }
    let ptr_li = ptr_li.borrow();
    let cap_li = cap_li.borrow();
    assert!(
      ptr_li.len() >= 3,
      "every inline request reached the handler"
    );
    let last_ptr = ptr_li[ptr_li.len() - 1];
    let last_cap = cap_li[cap_li.len() - 1];
    assert_ne!(last_ptr, 0, "the scratch buffer owns an allocation");
    assert!(
      last_cap >= b"inline".len(),
      "the scratch capacity is reused"
    );
    assert!(
      ptr_li[1..].iter().all(|ptr| *ptr == last_ptr),
      "the transmit scratch buffer must be reused"
    );
    assert!(
      cap_li[1..].iter().all(|cap| *cap == last_cap),
      "the transmit scratch capacity must not change"
    );
    client_stop.trigger();
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(20), try_join(server_task, client_task))
    .await
    .map_err(|_| io::Error::other("inline server did not stop"))??;
  Ok(())
}
